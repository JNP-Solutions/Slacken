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

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class TotalKmerSizeAggregatorProps extends AnyFunSuite with ScalaCheckPropertyChecks with Matchers {
  import Testing._

  def genomeSizes(tax: Taxonomy): Array[(Taxon, Long)] = {
    val genomeLengthMax = 1000000000
    val leafNodes = tax.taxa.filter(t => tax.isLeafNode(t))
    leafNodes.toArray.map(t => (t, scala.util.Random.nextInt(genomeLengthMax).toLong))
  }

  test("leaf node total k-mer counts are correctly measured") {
    forAll(taxonomies(100)) { tax =>
      val sizes = genomeSizes(tax)
      val sizeMap = sizes.toMap
      val agg = new TotalKmerSizeAggregator(tax, sizes)
      for { t <- tax.taxa } {
        if (tax.isLeafNode(t)) {
          sizeMap(t) should equal(agg.totKmerAverageS1(t))
          sizeMap(t) should equal(agg.totKmerAverageS2(t))
          sizeMap(t) should equal(agg.totKmerAverageS3(t))
        }
      }
    }
  }

  test("S1, S3, S3 stats are computed correctly for a simple taxonomy tree") {
    // Tree: ROOT (1) -> A (2), B (3)
    // A -> A1 (4), A2 (5)
    // Leaf sizes: A1 -> 100, A2 -> 200, B -> 300
    val nodes = Array(
      (1, 1, "root"),
      (2, 1, "genus"),
      (3, 1, "species"),
      (4, 2, "species"),
      (5, 2, "species")
    )
    val taxonomy = Taxonomy.fromNodesAndNames(nodes, nodes.iterator.map(n => (n._1, s"Taxon ${n._1}")), Seq.empty)
    val genomeSizes = Array[(Taxon, Long)]((4, 100), (5, 200), (3, 300))
    val agg = new TotalKmerSizeAggregator(taxonomy, genomeSizes)

    // For A (taxon 2):
    // Leaf children: A1 (100), A2 (200). Sum = 300, Count = 2. S1 = 150.0
    agg.totKmerAverageS1(2) should equal(150.0)
    // First children: A1 (100.0), A2 (200.0). Average of averages = 150.0
    agg.totKmerAverageS2(2) should equal(150.0)
    // S3: (150 * 2 + 150 * 2) / (2 + 2) = 150.0
    agg.totKmerAverageS3(2) should equal(150.0)

    // For ROOT (taxon 1):
    // Leaf children: 4 (100), 5 (200), 3 (300). Sum = 600, Count = 3. S1 = 200.0
    agg.totKmerAverageS1(Taxonomy.ROOT) should equal(200.0)
    // First children of ROOT: A (avg 150.0), B (avg 300.0). Average = 225.0
    agg.totKmerAverageS2(Taxonomy.ROOT) should equal(225.0)
    // S3 of ROOT: S1 * 3 + S2 * 2 / (3 + 2) = (200 * 3 + 225 * 2) / 5 = (600 + 450) / 5 = 210.0
    agg.totKmerAverageS3(Taxonomy.ROOT) should equal(210.0)
  }

}

