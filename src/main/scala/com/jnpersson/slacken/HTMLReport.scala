/*
 * This file is part of Slacken. Copyright (c) 2019-2026 Johan Nyström-Persson.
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

import com.jnpersson.slacken.Taxonomy.{NONE, ROOT, Rank, Root, Unclassified}

import java.io.PrintWriter

/** Generates a HTML version of the standard Krak1enReport.
 * This report also contains helpful links to descriptions of nodes in the taxonomy.
 *
 * */
class HTMLReport(sample: String, taxonomy: Taxonomy, counts: Array[(Taxon, Long)], reportZeros: Boolean = false)
  extends KrakenReport(taxonomy, counts, false, reportZeros) {

  def url(taxon: Taxon, title: String): Option[String] =
    Some(s"https://www.ncbi.nlm.nih.gov/datasets/taxonomy/$taxon/")

  override def dataColumnHeaders: String = "" +
    """
      |<th style="width: 5em">Perc</th>
      |<th style="width: 10em">Aggregate</th>
      |<th style="width: 5em">In taxon</th>""".stripMargin

  def header(): String = {
    s"""
      |<!doctype html>
      |<html>
      |  <head>
      |     <title>Slacken classification: sample $sample</title>
      |     <style>
      |     table {
      |       table-layout: fixed;
      |       border-collapse: collapse;
      |       font-family: Arial, Helvetica, sans-serif;
      |       color: #1e3a4d;
      |     }
      |     th {
      |      color: #2788c3;
      |     }
      |     th,
      |     td {
      |       padding: 0.2em;
      |     }
      |     tbody :nth-child(1),
      |     tbody :nth-child(2),
      |     tbody :nth-child(3),
      |     tbody :nth-child(4){
      |      text-align: right;
      |     }
      |     tbody :nth-child(5),
      |     tbody :nth-child(6) {
      |      text-align: left;
      |     }
      |     tbody tr:nth-child(odd) {
      |       background-color: #f2f2f2;
      |     }
      |     </style>
      |  </head>
      |  <body>
      |    <table>
      |      <thead>
      |        <tr>
      |           $dataColumnHeaders
      |          <th style="width: 7em">Taxon</th>
      |          <th>Rank</th>
      |          <th>Name</th>
      |        </tr>
      |      </thead>
      |      <tbody>
      |""".stripMargin
  }

  def footer(): String = {
    s"""
       |    </tbody>
       |    </table>
       |  </body>
       |</html>
       |""".stripMargin
  }

  def taxonLink(taxon: Taxon, name: String): String =
    url(taxon, name) match {
      case Some(url) => s"<a href='$url'>$name</a>"
      case None => name
    }

  override def dataColumns(taxid: Taxon): String = {
    val cladeCount = cladeTotals(taxid) //aggregate
    val taxonCount = taxonCounts(taxid)
    val percent = "%6.2f".format(100.0 * cladeCount / totalSequences)
    s"<td>$percent</td><td>$cladeCount</td><td>$taxonCount</td>"
  }

  override def reportLine(taxid: Taxon, rank: Rank, rankDepth: Int, depth: Int): String = {
    val depthString = if (rankDepth == 0) "" else rankDepth.toString
    val indent = "&nbsp;" * depth
    val name = taxonomy.getName(taxid).getOrElse("")

    s"<tr>${dataColumns(taxid)}<td>$taxid</td><td>${rank.code}$depthString</td><td>$indent${taxonLink(taxid, name)}</td></tr>"
  }

  override def reportDFS(output: PrintWriter): Unit = {
    val totalUnclassified = taxonCounts(NONE)
    if (totalUnclassified != 0 || reportZeros) {
      output.println(reportLine(NONE, Unclassified, 0, 0))
    }
    reportDFS(output, ROOT, Root, 0, 0)
  }

  override def print(output: PrintWriter): Unit = {
    try {
      output.print(header())
      reportDFS(output)
      output.print(footer())
    } finally {
      output.close()
    }
  }
}
