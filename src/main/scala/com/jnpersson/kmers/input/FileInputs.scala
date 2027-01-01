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

package com.jnpersson.kmers.input

import com.jnpersson.fastdoop.{IndexedFastaFormat, PartialSequence}
import com.jnpersson.kmers.{HDFSUtil, SeqLocation, SeqTitle}
import com.jnpersson.kmers.minimizer.InputFragment
import org.apache.hadoop.conf.{Configuration => HConfiguration}
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.Text
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{collect_list, input_file_name, lit, monotonically_increasing_id, size, slice,
    substring, try_element_at}
import org.apache.spark.sql.{Dataset, SparkSession}

import scala.collection.mutable
import scala.collection.parallel.immutable.ParVector
import scala.collection.parallel.mutable.ParArray

object FileInputs {

  val SAMPLE_ID_SEP: String = "\u0000"
  val SAMPLE_ID_REGEX: String = "^([^\u0000]+)\u0000"

  private val compressionExtensions = Seq(".gz", ".bz2", ".zst")
  private val sequenceExtensions    = Seq(".fastq", ".fasta", ".fna", ".fq", ".fa")

  private def stripSuffixIgnoreCase(s: String, suffixes: Seq[String]): String = {
    val lower = s.toLowerCase
    suffixes.find(lower.endsWith) match {
      case Some(ext) => s.substring(0, s.length - ext.length)
      case None => s
    }
  }

  /**
   * Extract a sample ID from a file path by taking its basename and stripping
   * at most one trailing known compression extension and at most one trailing known sequence extension.
   */
  def extractSampleId(file: String): String = {
    val trimmed = file.stripSuffix("/")
    val base = if (trimmed.isEmpty) "" else new Path(trimmed).getName
    val withoutComp = stripSuffixIgnoreCase(base, compressionExtensions)
    val sampleId = stripSuffixIgnoreCase(withoutComp, sequenceExtensions)
    if (sampleId.isEmpty) {
      throw new IllegalArgumentException(
        s"Could not derive a non-empty sample ID from file '$file'. Please use --sample-regex instead.")
    }
    sampleId
  }

  /**
   * Resolve and validate unique per-file (or per-pair in PairedEnd mode) sample IDs.
   * Throws IllegalArgumentException if paired-end file count is odd, any sample ID is empty,
   * or two distinct inputs resolve to the same sample ID.
   */
  def resolveSampleIds(files: Seq[String], inputGrouping: InputGrouping): Array[String] = {
    val representativeFiles = inputGrouping match {
      case PairedEnd =>
        if (files.size % 2 != 0) {
          throw new IllegalArgumentException(
            s"For paired end mode, please supply pairs of files (even number). ${files.size} files were supplied")
        }
        files.grouped(2).map(_.head).toArray
      case _ =>
        files.toArray
    }

    val seen = mutable.Map[String, String]()
    representativeFiles.map { file =>
      val sampleId = extractSampleId(file)
      seen.get(sampleId) match {
        case Some(existing) =>
          throw new IllegalArgumentException(
            s"Duplicate sample ID '$sampleId' derived from '$existing' and '$file'. " +
              "Please use --sample-regex to specify sample IDs explicitly.")
        case None =>
          seen(sampleId) = file
          sampleId
      }
    }
  }

  /** Remove non-existing paths from the file name list */
  def removeNonExisting(files: Array[String])(implicit spark: SparkSession): Array[String] =
    files.to(ParArray).filter(f => {
      if (HDFSUtil.fileExists(f)) {
        true
      } else {
        println(s"File does not exist (ignoring): $f")
        false
      }
    }).toArray

  /** Expand files (reading and processing @inputs.txt files) and filter out non-existing file names. */
  def expandFiles(files: Seq[String], filter: Boolean = true)(implicit spark: SparkSession): Array[String] =
    files.toArray.flatMap(f => {
      if (f.startsWith("@")) {
        println(s"Assuming that $f is a list of input files (using @ syntax)")
        val realName = f.substring(1)
        val raw = spark.read.textFile(realName).collect()
        if (filter)
          removeNonExisting(raw)
        else
          raw
      } else {
        Array(f)
      }
    })

}

/**
 * A set of input files that can be parsed into [[minimizer.InputFragment]]
 *
 * @param files files to read. A name of the format @list.txt will be parsed as a list of files.
 * @param k length of k-mers
 * @param inputGrouping whether input files are paired-end reads. If so, they are expected to appear in sequence, so that
 *                  the first file is a _1, the second a _2, the third a _1, etc.
 * @param sampleFromFile whether to derive sample IDs from input file names and prepend them to fragment headers
 * @param spark the SparkSession
 */
case class FileInputs(val files: Seq[String], k: Int, inputGrouping: InputGrouping = Ungrouped,
                      sampleFromFile: Boolean = false)(implicit spark: SparkSession) {
  protected val conf = new HConfiguration(spark.sparkContext.hadoopConfiguration)
  import spark.implicits._

  /** Clone these FileInputs with a different value of k. */
  def withK(newK: Int): FileInputs =
    new FileInputs(files, newK, inputGrouping, sampleFromFile)

  private val expandedFiles =
    FileInputs.expandFiles(files)

  private val sampleIds: Option[Array[String]] =
    if (sampleFromFile) {
      Some(FileInputs.resolveSampleIds(expandedFiles, inputGrouping))
    } else {
      None
    }

  /**
   * By looking at the file name and checking for the presence of a .fai file in the case of fasta,
   * obtain an appropriate InputReader for a single file.
   */
  private def forFile(file: String): InputReader = {
    val lower = file.toLowerCase
    val faiPath = file + ".fai"

    if (lower.endsWith("fq") || lower.endsWith("fastq")) {
      println(s"Assuming fastq format for $file")
      new FastqTextInput(file)
    } else if (lower.endsWith(".fq.gz") || lower.endsWith(".fastq.gz") ||
      lower.endsWith(".fq.bz2") || lower.endsWith(".fastq.bz2") ||
      lower.endsWith(".fq.zst") || lower.endsWith(".fastq.zst")) {
      println(s"Assuming compressed fastq format for $file")
      new FastqTextInput(file)
    } else if (HDFSUtil.fileExists(faiPath)) {
      println(s"$faiPath found. Using indexed fasta format for $file")
      new IndexedFastaInput(file, k)
    } else if (lower.endsWith(".gz") || lower.endsWith(".bz2") || lower.endsWith(".zst")) {
      println(s"Assuming compressed fasta format for $file")
      new FastaTextInput(file)
    } else {
      println(s"$faiPath not found. Assuming simple fasta format for $file")
      new FastaTextInput(file)
    }
  }

  /**
   * By looking at the file name and checking for the presence of a .fai file in the case of fasta,
   * obtain an appropriate InputReader for a single file.
   * Read the files as paired-end reads if the second file was supplied.
   */
  private def forPair(file: String, file2: String): PairedInputReader = {
    println(s"Identified paired end inputs: $file, $file2")
    new PairedInputReader(forFile(file), forFile(file2))
  }

  /**
   * Parse all files in this set as InputFragments
   *
   * @param withAmbiguous  whether to include ambiguous nucleotides. If not, the inputs will be split and only valid
   *                       nucleotides retained.
   * @param sampleFraction the fraction to sample, if any.
   */
  def getInputFragments(withAmbiguous: Boolean = false, sampleFraction: Option[Double] = None): Dataset[InputFragment] = {
    val readers: Array[InputReader] = inputGrouping match {
      case PairedEnd =>
        if (expandedFiles.size % 2 != 0) {
          throw new IllegalArgumentException(
            s"For paired end mode, please supply pairs of files (even number). ${expandedFiles.size} files were supplied")
        }
        expandedFiles.grouped(2).map(pair => forPair(pair(0), pair(1))).toArray
      case _ =>
        expandedFiles.map(forFile)
    }
    val readersWithSamples: Seq[(InputReader, Option[String])] = sampleIds match {
      case Some(ids) => readers.zip(ids.map(Some(_))).toSeq
      case None => readers.map(r => (r, None)).toSeq
    }
    val sep = FileInputs.SAMPLE_ID_SEP
    val fs = readersWithSamples.to(ParVector).map { case (reader, maybeSampleId) =>
      val fragments = reader.getInputFragments(sampleFraction)
      maybeSampleId match {
        case Some(sampleId) =>
          val prefix = sampleId + sep
          fragments.map(f => f.copy(header = prefix + f.header))
        case None =>
          fragments
      }
    }.seq
    val r = spark.sparkContext.union(fs.map(_.rdd)).
      toDS().
      repartition() //to spread the data in case of unevenly sized input files
    InputReader.postprocess(r, withAmbiguous)
  }

  /**
   * All sequence titles contained in this set of input files
   */
  def getSequenceTitles: Dataset[SeqTitle] = {
    val titles = expandedFiles.map(forFile(_)).map(_.getSequenceTitles)
    spark.sparkContext.union(titles.map(_.rdd).toList).toDS()
  }
}

object HadoopInputReader {
  val FIRST_LOCATION = 1

  def makeInputFragment(header: SeqTitle, location: SeqLocation, buffer: Array[Byte],
                        start: Int, end: Int): InputFragment = {
    val nucleotides = new String(buffer, start, end - start + 1)
    InputFragment(header, location, nucleotides, None)
  }
}

/**
 * A sequence input converter that reads data from one file using a specific
 * Hadoop format, making the result available as Dataset[InputFragment]
 * @param file the file to read
 */
abstract class HadoopInputReader[R <: AnyRef](file: String)(implicit spark: SparkSession) extends InputReader {
  protected val conf = new HConfiguration(sc.hadoopConfiguration)

  protected def loadFile(input: String): RDD[R]
  protected def rdd: RDD[R] = loadFile(file)

  protected[input] def getFragments(): Dataset[InputFragment]
}

/**
 * Reader for fasta records that are potentially multiline, but small enough to fit into a single string.
 * Huge sequences are best processed with the [[fastdoop.IndexedFastaFormat]] instead (.fna files)
 * Supports compression via Spark's text reader.
 */
class FastaTextInput(file: String)(implicit spark: SparkSession) extends HadoopInputReader[Array[String]](file) {
  import spark.implicits._
  import HadoopInputReader._

  protected def loadFile(input: String): RDD[Array[String]] = {
    import spark.implicits._

    def isLineSep(x: Char) =
      x == '\n' || x == '\r'

    spark.read.
      option("lineSep", ">").text(file).as[String]. //allows multi-line fasta records to be separated cleanly
      flatMap(x => {
        val firstLineSep = x.indexWhere(isLineSep)
        val nextNonLineSep = x.indexWhere(x => !isLineSep(x), firstLineSep + 1)

        if (firstLineSep != -1 && nextNonLineSep != -1) {
          Some(Array(
              x.substring(0, firstLineSep), //header line
              x.substring(nextNonLineSep). //remove newlines from the actual sequence
                replace("\n", "").
                replace("\r", "")
            ))
        } else {
          None
        }
      }).rdd
  }

  protected[input] def getFragments(): Dataset[InputFragment] =
    rdd.map(x => {
      val headerLine = x(0)
      val spaceIndex = headerLine.indexOf(' ')
      val id = if (spaceIndex != -1)
        headerLine.substring(0, spaceIndex)
      else
        headerLine
      val nucleotides = x(1)
      InputFragment(id, FIRST_LOCATION, nucleotides, None)
    }).toDS()

  def getSequenceTitles: Dataset[SeqTitle] =
    rdd.map(x => x(0)).toDS()
}

/**
 * Reader for fastq records. Supports compression via Spark's text input layer.
 */
class FastqTextInput(file: String)(implicit spark: SparkSession) extends HadoopInputReader[Array[String]](file) {
  import spark.implicits._
  import HadoopInputReader._

  protected def loadFile(input: String): RDD[Array[String]] = {
    import spark.implicits._

    spark.read.text(file).
      withColumn("file", input_file_name()).
      withColumn("rowId", monotonically_increasing_id()).
      withColumn("values", //group every 4 rows and give them the same recId
        collect_list($"value").over(Window.partitionBy("file").orderBy("rowId").rowsBetween(Window.currentRow, 3))
      ).
      where(
        //In a valid FASTQ record, line 1/4 begins with @ and line 3/4 begins with +.
        //The characters @ and + may sometimes also appear in quality scores.
        //Checking both at lines 1 and 3 is a robust way to identify the right position of the 4-line window even
        //in the presence of such confounding characters.
        (size($"values") === 4).and(
          substring(try_element_at($"values", lit(1)), 1, 1) === "@").and(
          substring(try_element_at($"values", lit(3)), 1, 1) === "+")
      ).
      select(slice($"values", 1, 2)).as[Array[String]] //Currently preserves only the header and the nucleotide string
  }.rdd

  def getSequenceTitles: Dataset[SeqTitle] =
    rdd.map(x => x(0)).toDS()

  protected[input] def getFragments(): Dataset[InputFragment] =
    rdd.map(ar => {
      val headerLine = ar(0)
      val firstSpace = headerLine.indexOf(' ')
      val id = if (firstSpace != -1)
        headerLine.substring(1, firstSpace) //remove leading 0
      else
        headerLine.substring(1)

      val nucleotides = ar(1)
      InputFragment(id, FIRST_LOCATION, nucleotides, None)
    }).toDS()
}

/**
 * Input reader for FASTA files containing potentially long sequences, with a .fai index
 * FAI indexes can be created with tools such as seqkit.
 * Uses [[fastdoop.IndexedFastaFormat]]
 *
 * @param file the file to read
 * @param k length of k-mers. Needed for this input format as k-mers will cross boundaries between file splits
 */
class IndexedFastaInput(file: String, k: Int)(implicit spark: SparkSession)
  extends HadoopInputReader[PartialSequence](file) {

  import spark.implicits._
  import HadoopInputReader._

  //Fastdoop parameter for correct overlap between partial sequences
  conf.set("k", k.toString)

  protected def loadFile(input: String): RDD[PartialSequence] =
    sc.newAPIHadoopFile(input, classOf[IndexedFastaFormat], classOf[Text], classOf[PartialSequence], conf).values

  def getSequenceTitles: Dataset[SeqTitle] =
    rdd.map(_.getKey).toDS().distinct()

  protected[input] def getFragments(): Dataset[InputFragment] = {
    val k = this.k

    rdd.map(partialSeq => {
      val kmers = partialSeq.getBytesToProcess
      val start = partialSeq.getStartValue
      if (kmers == 0) {
        InputFragment("", 0, "", None)
      } else {

        val extensionPart = new String(partialSeq.getBuffer, start + kmers, k - 1)
        val newlines = extensionPart.count(_ == '\n')

        //Newlines will be removed eventually, however we have to compensate for them here
        //to include all k-mers properly
        //Note: we assume that the extra part does not contain newlines itself

        //Although this code is general, for more than one newline in this part (as the case may be for a large k),
        //deeper changes to Fastdoop may be needed.
        //This value is 0-based inclusive of end
        val end = start + kmers - 1 + (k - 1) + newlines
        val useEnd = if (end > partialSeq.getEndValue) partialSeq.getEndValue else end

        val key = partialSeq.getKey.split(" ")(0)
        makeInputFragment(key, partialSeq.getSeqPosition, partialSeq.getBuffer, start, useEnd)
      }
    }).toDS()
  }
}
