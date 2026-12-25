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

package com.jnpersson.slacken

import com.jnpersson.kmers.TestGenerators.{dnaStrings, minimizerPriorities, ms}
import com.jnpersson.kmers.input.{FileInputs, Ungrouped}
import com.jnpersson.kmers.{HDFSUtil, IndexParams, MinimizerCLIConf, MinimizerFormats, NTSeq, SparkSessionTestWrapper, Testing => DTesting}
import com.jnpersson.kmers.minimizer.{InputFragment, MinSplitter}
import com.jnpersson.slacken.Taxonomy.Species
import org.apache.spark.sql.SparkSession
import org.scalacheck.Gen
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import java.nio.file.Files
import scala.annotation.tailrec
import scala.util.Random

class ClassifierTest extends AnyFunSuite with ScalaCheckPropertyChecks with SparkSessionTestWrapper with Matchers {

  implicit val sp: SparkSession = spark
  import spark.implicits._

  implicit val formats: MinimizerFormats[MinimizerCLIConf] = SlackenMinimizerFormats

  val numberOfGenomes = 100
  //multiply by 8 to make the leaf node level approximately right sized
  val taxonomy = DTesting.getSingle(Testing.taxonomies(numberOfGenomes * 8))

  val leafNodes = taxonomy.taxa.filter(taxonomy.isLeafNode).toList
  val genomes = DTesting.getList(dnaStrings(1000, 10000), leafNodes.size).
    zip(leafNodes).
    map(g => (s"Taxon${g._2 + 2}", g._1, g._2)) //header, nucleotides, taxon

  /** Simulate a random read from the given genome */
  def simulatedRead(genome: NTSeq, length: Int = 101): NTSeq = {
    val start = Random.nextInt(genome.length - length)
    genome.substring(start, start + length)
  }

  @tailrec
  private def simulateReads(length: Int, id: Int, acc: List[InputFragment] = Nil): List[InputFragment] = {
    if (id == 0) {
      acc
    } else {
      val genome = Random.nextInt(genomes.size)
      val read = simulatedRead(genomes(genome)._2, length)
      val taxon = genomes(genome)._3
      val title = s"$id:$taxon"
      val f = InputFragment(title, 0, read, None)
      simulateReads(length, id - 1, f :: acc)
    }
  }

  def randomReads(minLen: Int, maxLen: Int): Gen[InputFragment] =
    dnaStrings(minLen, maxLen).map(ntseq => InputFragment("", 0, ntseq, None))

  /* Note: this test is probabilistic and relies on randomly generated DNA sequences
     not having enough k-mers in common.
   */
  def randomGenomesTest(makeIdx: (IndexParams, Taxonomy) => KeyValueIndex, maxM: Int): Unit = {
    //Simulate very long reads to reduce the risk of misclassification by chance in random data
    val reads = simulateReads(200, 1000).toDS()
    val genomesDS = genomes.toDF("header", "nucleotides", "taxon")
    val genomesLabels = genomesDS.select("taxon", "nucleotides").
      as[(Taxon, NTSeq)].cache()

    val noiseReads = DTesting.getList(randomReads(200, 200), 1000).
      zipWithIndex.map(x => x._1.copy(header = x._2.toString)).toDS()

    val location = "testData/slacken/slacken_test_random"

    //As this test is slow, we limit the number of checks
    forAll((Gen.choose(15, maxM + 30), "k"), (ms(maxM), "m"), minSuccessful(5)) { (k, m) =>
      whenever (15 <= m && m <= k) {
        forAll(minimizerPriorities(m), minSuccessful(2)) { mp =>
          println(mp)
          val splitter = MinSplitter(mp, k)
          val params = IndexParams(spark.sparkContext.broadcast(splitter), 16, location)
          val idx = makeIdx(params, taxonomy)

          val minimizers = idx.makeRecords(genomesLabels, true)

          //The property of known reads classifying correctly.
          val cls = new Classifier(idx.withRecords(minimizers))
          val subjectsHits = cls.collectHitsBySequence(reads)

          val cpar = ClassifyParams(1, withUnclassified = true)

          val bcTax = idx.bcTaxonomy
          cls.classifyHits(subjectsHits, cpar, 0.0).filter(hit => {
            //Check that each read got classified to the expected taxon or one of its ancestors.
            //In the generated reads the title contains the taxon, as a bookkeeping trick.
            val expTaxon = hit.title.split(":")(1).toInt

            !(!hit.classified || bcTax.value.hasAncestor(expTaxon, hit.taxon))
          }
          ).isEmpty should be(true)

          //the property of noise reads not classifying.
          //This check is currently commented out as random data is not a reliable way to test this.
          //K-mers have a chance of coming from known genomes.
//          if (m >= 30) {
//            val subjectsHits = cls.collectHitsBySequence(noiseReads)
//            cls.classifyHits(subjectsHits, cpar, 0.0).filter(r =>
//              r.classified
//            ).isEmpty should be(true)
//          }
        }
      }
    }
  }

  test("Classify with random genomes, KeyValue method") {
    randomGenomesTest((params, taxonomy) => new KeyValueIndex(spark.emptyDataFrame, params, taxonomy), 128)
  }

  test("Direct input classification") {
    val location = "testData/slacken/slacken_test_kv"
    val k = 35
    val m = 31
    val s = 7
    val idx = TestData.indexWithRecords(k, m, s, Some(location))

    //Currently, this is testing the code path without validating the result
    val reads = simulateReads(100, 1000).toDF()
    val slk = new Slacken(idx, false, None, 0, 2, true)
    val classified = slk.classifyReads(reads)
    slk.writeReports(classified, "testData/slacken/di_out")
  }

  test("Dynamic index") {
    val k = 35
    val m = 31
    val s = 7
    val idx = TestData.indexWithRecords(k, m, s, None)
    val cpar = ClassifyParams(2, true)

    val criteria = List(MinimizerTotalCount(100), MinimizerDistinctCount(100),
      ClassifiedReadCount(10, 0))

    val reads = simulateReads(200, 1000).toDS().cache()
    for { c <- criteria } {
      println(s"Testing: $c")
      val dyn = new Dynamic(idx, TestData.library(k),
        Species, c, cpar,
        None, "")

      //Testing the basic code path for dynamic classification.
      //The results aren't yet checked for correctness.
      val (records, taxa) = dyn.makeRecords(reads, None)
      val cls = new Classifier(idx.withRecords(records))
      val hits = cls.collectHitsBySequence(reads)
    }
    reads.unpersist()
  }

  test("File-based multi-sample classification with Classifier and SQLClassifier") {
    val tmpDir = Files.createTempDirectory("slacken-sample-from-file")
    try {
      val (k, m) = (35, 21)
      val splitter = MinSplitter(DTesting.getSingle(minimizerPriorities(m)), k)
      val params = IndexParams(spark.sparkContext.broadcast(splitter), 8, tmpDir.resolve("idx").toString)
      val idx = new KeyValueIndex(spark.emptyDataFrame, params, taxonomy)

      val sampleNames = Seq("sample.A", "sample_B")
      val samples = sampleNames.zip(genomes.take(sampleNames.size))
      val expectedTaxa = samples.map { case (s, (_, _, taxon)) => s -> taxon }.toMap

      val genomesLabels = samples.map { case (_, (_, seq, taxon)) => (taxon, seq) }.toDS()
      val cls = new Classifier(idx.withRecords(idx.makeRecords(genomesLabels, true)))

      // Distinct files with identical read headers
      val readHeader = "shared_read_id"
      val files = samples.map { case (name, (_, seq, _)) =>
        val path = tmpDir.resolve(s"$name.fasta")
        Files.writeString(path, s">$readHeader\n${simulatedRead(seq, 200)}\n")
        path.toString
      }

      val fragments = new FileInputs(files, k, Ungrouped, sampleFromFile = true).
        getInputFragments(withAmbiguous = false).cache()
      try {
        val baseParams = ClassifyParams(
          minHitGroups = 1,
          withUnclassified = true,
          sampleRegex = Some(FileInputs.SAMPLE_ID_REGEX),
          stripSamplePrefix = true
        )

        def assertClassifiedSamples(results: Seq[(String, Boolean, Taxon)]): Unit = {
          results.length should equal(expectedTaxa.size)
          val bySample = results.map { case (s, c, t) => s -> (c, t) }.toMap
          bySample.keySet should equal(expectedTaxa.keySet)
          expectedTaxa.foreach { case (sample, expectedTaxon) =>
            val (isClassified, taxon) = bySample(sample)
            isClassified should be(true)
            taxonomy.hasAncestor(expectedTaxon, taxon) should be(true)
          }
        }

        def assertWrittenOutputs(outName: String, cpar: ClassifyParams, checkPerRead: Boolean): Unit = {
          val outBase = tmpDir.resolve(outName).toString
          cls.classifyAndWrite(fragments, outBase, cpar)
          val outDir = Classifier.thresholdOutputLocation(outBase, cpar.thresholds.head, cpar)
          sampleNames.foreach { sample =>
            HDFSUtil.fileExists(Classifier.reportOutputLocation(outDir, sample)) should be(true)
            if (checkPerRead) {
              HDFSUtil.fileExists(Classifier.perReadOutputsLocation(outDir, sample)) should be(true)
            }
          }
        }

        // 1. Per-read Classifier mode (perReadOutput = true)
        val perReadParams = baseParams.copy(perReadOutput = true)
        val classified = cls.classifyHits(cls.collectHitsBySequence(fragments), perReadParams, 0.0).collect()
        assertClassifiedSamples(classified.map(r => (r.sampleId, r.classified, r.taxon)))
        classified.foreach { r =>
          r.title should equal(readHeader)
          r.outputLine should startWith(s"C\t$readHeader\t")
        }
        assertWrittenOutputs("out_per_read", perReadParams, checkPerRead = true)

        // 2. Report-only SQLClassifier mode (perReadOutput = false)
        val reportOnlyParams = baseParams.copy(perReadOutput = false)
        val sqlRows = cls.classify(fragments, reportOnlyParams, 0.0).as[(String, Boolean, Taxon)].collect()
        assertClassifiedSamples(sqlRows)
        assertWrittenOutputs("out_report_only", reportOnlyParams, checkPerRead = false)
      } finally {
        fragments.unpersist()
      }
    } finally {
      HDFSUtil.deleteRecursive(tmpDir.toString)
    }
  }
}
