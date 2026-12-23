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

import com.jnpersson.kmers.{HDFSUtil, NTSeq}
import com.jnpersson.kmers.input.{FileInputs, InputReader}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions.{count, udf}
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}

import scala.collection.BitSet

/** A library containing some number of genomes (or scaffolds, contigs, unitigs etc) labelled with taxa.
 */
trait GenomeSource {

  /** Load the taxa and sequences present in this genome source. */
  def taxaAndSequences(taxonFilter: Option[BitSet] = None, withAmbiguous: Boolean = false)(implicit spark: SparkSession): Dataset[(Taxon, NTSeq)] = {
    import spark.implicits._
    taxaAndFragments(taxonFilter, withAmbiguous).select("taxon", "nucleotides").as[(Taxon, NTSeq)]
  }

  def taxaAndFragments(taxonFilter: Option[BitSet] = None, withAmbiguous: Boolean = false): DataFrame

  /** The taxa potentially present in this genome source */
  def taxonSet(taxonomy: Taxonomy)(implicit spark: SparkSession): BitSet = {
    import spark.implicits._

    //Collect a set of all taxa that have sequence in the library, and their ancestors
    //This (reading the labels file) is more efficient than reading the entire library and looking for distinct taxa,
    //but if the two diverge, then the label file will be taken as the source of truth here.
    val withSequence = BitSet.empty ++
      taxonLabels.select("taxon").distinct().as[Taxon].collect()
    taxonomy.taxaWithAncestors(withSequence)
  }

  /** The same genomes with a different k-mer length */
  def withK(k: Int): GenomeSource

  /** The seqid2taxid map */
  def taxonLabels: DataFrame
}


/** A library containing some number of genomes (or scaffolds, contigs, unitigs etc) labelled with taxa.
 *
 * @param inputs Input genome sequence files
 * @param labelFiles path to seqid2taxid map
 */
class GenomeLibrary(inputs: FileInputs, labelFiles: List[String])(implicit spark: SparkSession)
  extends GenomeSource {

  println(s"Label files: $labelFiles")

  override def withK(k: Int): GenomeSource =
    new GenomeLibrary(inputs.copy(k = k), labelFiles)

  override def taxonLabels: DataFrame = {
    import spark.implicits._

    labelFiles.filter(HDFSUtil.fileExists(_)).map(l =>
        GenomeLibrary.getTaxonLabels(l)
      ).foldLeft(spark.emptyDataset[(String, Taxon)].toDF("header", "taxon"))(_ union _)
      .toDF("header", "taxon")
  }

  protected def getFragments(withAmbiguous: Boolean) = {
    val r = inputs.getInputFragments(withAmbiguous = true)

    if (!withAmbiguous)
      InputReader.removeInvalid(r)
    else r
  }

  def taxaAndFragments(taxonFilter: Option[BitSet] = None, withAmbiguous: Boolean = false): DataFrame = {
    import spark.implicits._

    val titlesTaxa = taxonLabels
    val idSeqDF = getFragments(withAmbiguous)
    val r = idSeqDF.join(titlesTaxa, List("header")).
      select("taxon", "nucleotides", "header", "location")

    taxonFilter match {
      case Some(tf) =>
        val presentTaxon = udf((x: Taxon) => tf.contains(x))
        r.filter(presentTaxon($"taxon"))
      case None => r
    }
  }
}

object GenomeLibrary {

  /** For a numerical rank (depth), produce a human-readable taxonomic rank, such as "genus" */
  val numericalRankToStrUdf: UserDefinedFunction =
    udf((x: Int) =>
      Taxonomy.rankValues.find(_.depth == x).map(_.title).getOrElse("???"))

  /**
   * Read a taxon label file (TSV format, seqid2taxid.map)
   * Maps sequence id to taxon id.
   * This file is expected to be small (the data will be broadcast)
   * @param file Path to the file
   * @return
   */
  def getTaxonLabels(file: String)(implicit spark: SparkSession): DataFrame = {
    import spark.implicits._
    println(s"Reading $file")
    spark.read.option("sep", "\t").csv(file).
      select($"_c0".as("header"), $"_c1".cast("int").as("taxon"))
  }
  /** Show statistics for a taxon label file */
  def inputStats(seqid2taxid: DataFrame, tax: Taxonomy)(implicit spark: SparkSession): Unit = {
    import spark.implicits._

    //Taxa from the taxon to genome mapping file
    val labelledNodes = seqid2taxid.select("taxon").distinct().as[Taxon].collect()
    val invalidLabelledNodes = labelledNodes.filter(x => !tax.isDefined(x))
    if (invalidLabelledNodes.nonEmpty) {
      println(s"${invalidLabelledNodes.length} unknown genomes in seqid2taxid were not indexed (missing from the taxonomy):")
      println(invalidLabelledNodes.toList)
    }

    val nonLeafLabelled = labelledNodes.filter(x => !tax.isLeafNode(x))
    if (nonLeafLabelled.nonEmpty) {
      println(s"${nonLeafLabelled.length} non-leaf genomes in seqid2taxid")
      //      println(nonLeafLabelled.toList)
    }

    val validLabelled = labelledNodes.filter(x => tax.isDefined(x))
    val max = tax.countDistinctTaxaWithAncestors(validLabelled)
    println(s"${validLabelled.length} valid taxa in input sequences described by seqid2taxid (maximal implied tree size $max)")
    println(s"Max leaf nodes in resulting database: ${validLabelled.length - nonLeafLabelled.length}")
  }
}
