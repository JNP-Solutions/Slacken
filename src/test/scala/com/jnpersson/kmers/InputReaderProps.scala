/*
 * This file is part of Slacken. Copyright (c) 2019-2025 Johan Nyström-Persson.
 *
 * Slacken is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 *  Slacken is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 * along with Slacken.  If not, see <https://www.gnu.org/licenses/>.
 */

package com.jnpersson.kmers

import com.jnpersson.kmers.input.{FileInputs, InputGrouping, PairedEnd, Ungrouped}
import com.jnpersson.kmers.minimizer.InputFragment
import com.jnpersson.kmers.util.DNAHelpers
import com.jnpersson.slacken.Testing._
import org.apache.spark.sql.SparkSession
import org.scalacheck.{Gen, Shrink}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import org.scalatest.matchers.should.Matchers._

import java.nio.file.{Files, Path => FPath}

/** Test the input reader using synthetic files of the various input formats.
  */
class InputReaderProps extends AnyFunSuite with SparkSessionTestWrapper with ScalaCheckPropertyChecks {
  import TestGenerators._

  implicit val sp: SparkSession = spark

  val k = 35

  def generateFileName(extension: String): FPath =
    Files.createTempFile(null, extension)

  //Read files using InputReader
  def readFiles(files: Seq[String], grouping: InputGrouping = Ungrouped, sampleFromFile: Boolean = false): FileInputs =
    new FileInputs(files, k, grouping, sampleFromFile)

  def removeSeparators(x: String): String =
    x.replaceAll("[\n\r]+", "")

  //File format generators
  case class SeqRecordFile(records: List[(String, InputFragment)], lineSeparator: String) {
    override def toString: String =
      records.map(_._1).mkString("")

    //Write a file using spark's text writer, using the specified compression
    def write(path: String, compression: String) = {
      import spark.implicits._
      val lines = records.map(_._1).toDS()
      lines.coalesce(1). //write as a single partition
        write.
        mode("overwrite").
        option("lineSep", lineSeparator). //the line separator is already inserted
        option("compression", compression).
        text(path)
    }
  }

  //Do not shrink an individual record
  implicit def shrinkPair: Shrink[(InputFragment, String)] = Shrink { _ => Stream.empty }

  val fastqQuality =
    (33 to 126).map(_.toChar)

  def compressionFormats: Gen[SeqTitle] =
    Gen.oneOf(List("none", "gzip", "bzip2"))

  def compExtension(compression: String): String = compression match {
    case "gzip" => ".gz"
    case "bzip2" => ".bz2"
    case _ => ""
  }

  def fastaRecord(id: String, dnaSeqs: List[NTSeq], lineSep: String): (String, InputFragment) = {
    val sequence = dnaSeqs.mkString("")
    val record = s">$id$lineSep" + dnaSeqs.mkString(lineSep)
    (record, InputFragment(id, 0, sequence, None))
  }

  //lines have different length, to simulate a complex fasta file
  //Pairs of (file data, expected input fragment)
  def fastaFileShortSequences(lineSep: String, seqGen: Gen[NTSeq]): Gen[(String, InputFragment)] =
    for {
      lines <- Gen.choose(1, 10)
      dnaSeqs <- Gen.listOfN(lines, seqGen)
      id <- Gen.stringOfN(10, Gen.alphaNumChar)
    } yield fastaRecord(id, dnaSeqs, lineSep)

  def pairedFastaShortSequences(lineSep: String, seqGen: Gen[NTSeq]): Gen[((String, InputFragment), (String, InputFragment))] =
    for {
      lines <- Gen.choose(1, 10)
      dnaSeqs <- Gen.listOfN(lines, seqGen)
      id <- Gen.stringOfN(10, Gen.alphaNumChar)
      r1 = fastaRecord(s"$id/1", dnaSeqs, lineSep)
      rcSeqs = dnaSeqs.reverse.map(DNAHelpers.reverseComplement)
      r2 = fastaRecord(s"$id/2", rcSeqs, lineSep)
    } yield (r1, r2)

  def fastqFileShortSequences(lineSep: String, seqGen: Gen[NTSeq]): Gen[(String, InputFragment)] =
    for {
      dnaSeq <- seqGen
      id <- Gen.stringOfN(10, Gen.alphaNumChar)
      quality <- Gen.stringOfN(dnaSeq.length, Gen.oneOf(fastqQuality))
      record = s"@$id$lineSep$dnaSeq$lineSep+$lineSep$quality"
      fragment = InputFragment(id, 0, dnaSeq, None)
    } yield (record, fragment)

  def lineSeparators: Gen[String] =
    Gen.oneOf(List("\n", "\r\n", "\r"))

  def fastaFiles(seqGen: Gen[NTSeq]): Gen[SeqRecordFile] =
    for {
      lineSep <- lineSeparators
      n <- Gen.choose(1, 10)
      records <- Gen.listOfN(n, fastaFileShortSequences(lineSep, seqGen))
    } yield SeqRecordFile(records, lineSep)

  def pairedFastaFiles(seqGen: Gen[NTSeq]): Gen[(SeqRecordFile, SeqRecordFile)] =
    for {
      lineSep <- lineSeparators
      n <- Gen.choose(1, 10)
      pairs <- Gen.listOfN(n, pairedFastaShortSequences(lineSep, seqGen))
    } yield (SeqRecordFile(pairs.map(_._1), lineSep), SeqRecordFile(pairs.map(_._2), lineSep))

  def fastqFiles(seqGen: Gen[NTSeq]): Gen[SeqRecordFile] =
    for {
      lineSep <- lineSeparators
      n <- Gen.choose(1, 10)
      records <- Gen.listOfN(n, fastqFileShortSequences(lineSep, seqGen))
    } yield SeqRecordFile(records, lineSep)

  def testFileFormat(fileGen: Gen[SeqRecordFile], extension: String, withAmbiguous: Boolean): Unit = {
    forAll(fileGen, compressionFormats) { case (file, comp) =>
      val loc = generateFileName(extension + compExtension(comp)).toString
      file.write(loc, comp)
      val inputs = readFiles(List(loc))
      val fragments = file.records.map(pair => (pair._2.header, pair._2.nucleotides)).sortBy(_._1)
      val got = inputs.getInputFragments(withAmbiguous = withAmbiguous).collect().
        toList.sortBy(_.header).map(r =>
        (r.header, removeSeparators(r.nucleotides))
      )
      got should equal(fragments)
      removeFile(loc)
    }
  }

  test("fasta reads fragment reading") {
    testFileFormat(fastaFiles(dnaStringsMixedCaseWithAmbig(k, 100)), ".fasta", true)
    testFileFormat(fastaFiles(dnaStringsMixedCase(k, 100)), ".fasta", false)
  }

  test("fastq reads fragment reading") {
    testFileFormat(fastqFiles(dnaStringsMixedCaseWithAmbig(k, 200)), ".fastq", true)
    testFileFormat(fastqFiles(dnaStringsMixedCase(k, 200)), ".fastq", false)
  }

  test("fastq reading handles quality strings starting with @ on the last record") {
    val seq1 = "ACGT" * 10
    val seq2 = "TGCA" * 10
    val qual1 = "+" + ("I" * (seq1.length - 1))
    val qual2 = "@" + ("I" * (seq2.length - 1))
    val records = List(
      (s"@read1\n$seq1\n+\n$qual1", InputFragment("read1", 0, seq1, None)),
      (s"@read2\n$seq2\n+\n$qual2", InputFragment("read2", 0, seq2, None))
    )
    val file = SeqRecordFile(records, "\n")
    val loc = generateFileName(".fastq").toString
    withTempFiles(Seq(loc)) {
      file.write(loc, "none")
      val inputs = readFiles(List(loc))
      val got = inputs.getInputFragments(withAmbiguous = false).collect().
        toList.sortBy(_.header).map(r => (r.header, removeSeparators(r.nucleotides)))
      got should equal(List(("read1", seq1), ("read2", seq2)))
    }
  }

  private def writeTempFasta(file: SeqRecordFile, comp: String, suffix: String = ""): String = {
    val loc = generateFileName(suffix + ".fasta" + compExtension(comp)).toString
    file.write(loc, comp)
    loc
  }

  private def taggedHeader(loc: String, header: String): String =
    s"${FileInputs.extractSampleId(loc)}${FileInputs.SAMPLE_ID_SEP}$header"

  private def collectFragments(inputs: FileInputs, withAmbiguous: Boolean = true): List[(String, String, Option[String])] =
    inputs.getInputFragments(withAmbiguous = withAmbiguous).collect().toList.
      map(r => (r.header, removeSeparators(r.nucleotides), r.nucleotides2.map(removeSeparators))).
      sortBy(_._1)

  private def expectDuplicateSampleId(expectedId: String)(block: => Any): Unit = {
    val ex = intercept[IllegalArgumentException](block)
    ex.getMessage should include(expectedId)
    ex.getMessage should include("--sample-regex")
  }

  test("extractSampleId strips known compression and sequence extensions") {
    val validCases = Seq(
      "/path/to/sample001.fasta.bz2" -> "sample001",
      "s3://bucket/dir/sample.002.fastq.gz" -> "sample.002",
      "hdfs://namenode:8020/data/sample003.fq" -> "sample003",
      "SAMPLE004.FNA.ZST" -> "SAMPLE004",
      "sample005.fa" -> "sample005",
      "sample006" -> "sample006",
      "sample007.txt" -> "sample007.txt",
      "sample008.fa.gz.bz2" -> "sample008.fa.gz"
    )
    validCases.foreach { case (path, expected) =>
      FileInputs.extractSampleId(path) should equal(expected)
    }

    Seq(".fasta.gz", "/dir/.fq", "").foreach { invalid =>
      an[IllegalArgumentException] should be thrownBy FileInputs.extractSampleId(invalid)
    }
  }

  test("resolveSampleIds handles single-end, paired-end, duplicates, and odd paired counts") {
    FileInputs.resolveSampleIds(
      Seq("/dir1/sample001.fasta.bz2", "s3://b/sample.002.fastq.gz"),
      Ungrouped
    ) should equal(Array("sample001", "sample.002"))

    FileInputs.resolveSampleIds(
      Seq("sampleA_1.fq.gz", "sampleA_2.fq.gz", "sampleB_1.fq.gz", "sampleB_2.fq.gz"),
      PairedEnd
    ) should equal(Array("sampleA_1", "sampleB_1"))

    expectDuplicateSampleId("sample001") {
      FileInputs.resolveSampleIds(
        Seq("/dir1/sample001.fasta.gz", "/dir2/sample001.fq.bz2"),
        Ungrouped
      )
    }

    expectDuplicateSampleId("sampleA_1") {
      FileInputs.resolveSampleIds(
        Seq("/dir1/sampleA_1.fq.gz", "/dir1/sampleA_2.fq.gz", "/dir2/sampleA_1.fastq", "/dir2/sampleA_2.fastq"),
        PairedEnd
      )
    }

    an[IllegalArgumentException] should be thrownBy FileInputs.resolveSampleIds(
      Seq("sampleA_1.fq.gz"),
      PairedEnd
    )
  }

  test("FileInputs with sampleFromFile tags headers for single-end files") {
    val fileGen = fastaFiles(dnaStringsMixedCaseWithAmbig(k, 100))
    forAll(fileGen, fileGen, compressionFormats, compressionFormats) { case (file1, file2, comp1, comp2) =>
      val written = Seq((file1, comp1), (file2, comp2)).map { case (f, c) => (f, writeTempFasta(f, c)) }
      withTempFiles(written.map(_._2)) {
        val inputs = readFiles(written.map(_._2), Ungrouped, sampleFromFile = true)
        val expected = written.flatMap { case (file, loc) =>
          file.records.map { case (_, f) => (taggedHeader(loc, f.header), f.nucleotides, None) }
        }.sortBy(_._1)

        collectFragments(inputs) should equal(expected)
      }
    }
  }

  test("FileInputs with sampleFromFile tags headers for paired-end files") {
    val pairGen = pairedFastaFiles(dnaStringsMixedCaseWithAmbig(k, 100))
    forAll(pairGen, pairGen, compressionFormats, compressionFormats) { case (pair1, pair2, comp1, comp2) =>
      val written = Seq((pair1, comp1), (pair2, comp2)).map { case ((r1, r2), c) =>
        (r1, r2, writeTempFasta(r1, c, "_1"), writeTempFasta(r2, c, "_2"))
      }
      val listFile = generateFileName(".txt")
      val allPaths = written.flatMap { case (_, _, l1, l2) => Seq(l1, l2) }
      withTempFiles(allPaths :+ listFile.toString) {
        Files.writeString(listFile, allPaths.mkString("\n") + "\n")

        val inputs = readFiles(Seq("@" + listFile.toString), PairedEnd, sampleFromFile = true)
        val expected = written.flatMap { case (r1, r2, l1, _) =>
          r1.records.zip(r2.records).map { case ((_, f1), (_, f2)) =>
            (taggedHeader(l1, f1.header.stripSuffix("/1")), f1.nucleotides, Some(f2.nucleotides))
          }
        }.sortBy(_._1)

        collectFragments(inputs) should equal(expected)
      }
    }
  }

  test("FileInputs with sampleFromFile rejects duplicate sample IDs and odd paired lists") {
    withTempDir("sample-from-file-validation") { tmpDir =>
      val file = Testing.getSingle(fastaFiles(dnaStringsMixedCase(k, 100)))
      val f1 = tmpDir.resolve("sample001.fasta")
      val f1Dup = Files.createDirectory(tmpDir.resolve("sub")).resolve("sample001.fa.gz")
      val f2 = tmpDir.resolve("sample002.fasta")
      Seq((f1, "none"), (f1Dup, "gzip"), (f2, "none")).foreach { case (p, comp) =>
        file.write(p.toString, comp)
      }

      expectDuplicateSampleId("sample001") {
        readFiles(Seq(f1.toString, f1Dup.toString), Ungrouped, sampleFromFile = true)
      }

      val oddListFile = tmpDir.resolve("odd_list.txt")
      Files.writeString(oddListFile, Seq(f1, f1Dup, f2).mkString("\n") + "\n")
      an[IllegalArgumentException] should be thrownBy {
        readFiles(Seq("@" + oddListFile.toString), PairedEnd, sampleFromFile = true)
      }
    }
  }

}
