/*****************************************************************************
 *
 * This MobilityDB code is provided under The PostgreSQL License.
 * Copyright (c) 2020-2026, Université libre de Bruxelles and MobilityDB
 * contributors
 *
 * Permission to use, copy, modify, and distribute this software and its
 * documentation for any purpose, without fee, and without a written
 * agreement is hereby granted, provided that the above copyright notice and
 * this paragraph and the following two paragraphs appear in all copies.
 *
 * IN NO EVENT SHALL UNIVERSITE LIBRE DE BRUXELLES BE LIABLE TO ANY PARTY FOR
 * DIRECT, INDIRECT, SPECIAL, INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING
 * LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS DOCUMENTATION,
 * EVEN IF UNIVERSITE LIBRE DE BRUXELLES HAS BEEN ADVISED OF THE POSSIBILITY
 * OF SUCH DAMAGE.
 *
 * UNIVERSITE LIBRE DE BRUXELLES SPECIFICALLY DISCLAIMS ANY WARRANTIES,
 * INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY
 * AND FITNESS FOR A PARTICULAR PURPOSE. THE SOFTWARE PROVIDED HEREUNDER IS ON
 * AN "AS IS" BASIS, AND UNIVERSITE LIBRE DE BRUXELLES HAS NO OBLIGATIONS TO
 * PROVIDE MAINTENANCE, SUPPORT, UPDATES, ENHANCEMENTS, OR MODIFICATIONS.
 *
 *****************************************************************************/

package org.mobilitydb.spark;

import functions.GeneratedFunctions;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mobilitydb.spark.sql.MobilitySparkSql;
import org.mobilitydb.spark.sql.types.TFloat;
import org.mobilitydb.spark.sql.types.TGeomPoint;
import org.mobilitydb.spark.sql.types.TInt;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The typed Spark SQL surface the spark-sql engine of JMEOS's codegen_jvm.py generates from the
 * overloads the Flink SQL surface uses: the queries MobilityFlink's GeneratedSqlSurfaceTest
 * asserts, answered alike, and the cases of one Spark name over overloads whose result types
 * differ, which the type of each MEOS value lets Spark resolve while it plans the call.
 */
class GeneratedSqlSurfaceTest {

    private static SparkSession spark;
    private static String tfloat;
    private static String tint;

    @BeforeAll
    static void init() {
        tfloat = "tfloatFromHexWKB('" + TFloat.encode(GeneratedFunctions.tfloat_in(
                "[1@2020-01-01 00:00:00+00, 3@2020-01-03 00:00:00+00]")) + "')";
        tint = "tintFromHexWKB('" + TInt.encode(GeneratedFunctions.tint_in(
                "[1@2020-01-01 00:00:00+00, 2@2020-01-02 00:00:00+00, 1@2020-01-03 00:00:00+00]"))
                + "')";
        spark = SparkSession.builder().appName("sql-surface").master("local[1]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.datetime.java8API.enabled", "true")
                .getOrCreate();
        MobilitySparkSql.registerAll(spark);
    }

    @AfterAll
    static void stopSpark() {
        if (spark != null) {
            spark.stop();
        }
    }

    private static Object scalar(String sql) {
        return spark.sql(sql).collectAsList().get(0).get(0);
    }

    private static String type(String sql) {
        return spark.sql(sql).schema().fields()[0].dataType().simpleString();
    }

    private static String tgeompoint(String text) {
        return "tgeompointFromHexEWKB('" + TGeomPoint.encode(GeneratedFunctions.tgeompoint_in(text)) + "')";
    }

    @Test
    void accessorsReadTheValue() {
        assertEquals("tfloat", type("SELECT " + tfloat));
        assertEquals(2, scalar("SELECT numInstants(" + tfloat + ")"));
        assertEquals(1.0, scalar("SELECT startValue(" + tfloat + ")"));
    }

    @Test
    void overloadsResolveByArgumentType() {
        assertEquals(3.0, scalar("SELECT startValue(tAdd(" + tfloat + ", 2.0))"));
        assertEquals(2, scalar("SELECT numInstants(tAdd(" + tfloat + ", " + tfloat + "))"));
        // one name over overloads whose result types differ: an int over a tint, a double over
        // a tfloat, as PostgreSQL answers them
        assertEquals(2, scalar("SELECT maxValue(" + tint + ")"));
        assertEquals("int", type("SELECT maxValue(" + tint + ")"));
        assertEquals(3.0, scalar("SELECT maxValue(" + tfloat + ")"));
        assertEquals("double", type("SELECT maxValue(" + tfloat + ")"));
        assertEquals(2, scalar("SELECT max(maxValue(v)) FROM (SELECT " + tint + " AS v)"));
        assertThrows(Exception.class, () -> scalar("SELECT maxValue(CAST('x' AS BINARY))"));
    }

    @Test
    void aNameSparkOwnsStaysSparksAndMeosTakesTheClassName() {
        assertEquals(1.0, scalar("SELECT spanLower(floatspanFromText('[1, 3]'))"));
        assertEquals("abc", scalar("SELECT lower('ABC')"));
        assertEquals(new java.math.BigDecimal("3"), scalar("SELECT round(2.5)"));
        assertEquals(List.of(2, 4), spark.sql("SELECT transform(array(1, 2), x -> x * 2)")
                .collectAsList().get(0).getList(0));
        assertThrows(Exception.class, () -> scalar("SELECT lower(floatspanFromText('[1, 3]'))"));
    }

    @Test
    void aDecimalReachesTheOverloadTakingAFloat() {
        // PostgreSQL's tbox(numeric) is the box of the number as a float, which a decimal
        // reaches here by widening to the overload taking a double, as the literal 1.5 does
        Row r = spark.sql("SELECT asText(tbox(CAST(1.5 AS DOUBLE))), "
                + "asText(tbox(CAST(1.5 AS DECIMAL(2,1)))), asText(tbox(1.5))").collectAsList().get(0);
        assertEquals("TBOXFLOAT X([1.5, 1.5])", r.get(0));
        assertEquals(r.get(0), r.get(1));
        assertEquals(r.get(0), r.get(2));
    }

    @Test
    void aTemporalPointTakesAnotherSpatialReferenceSystem() {
        // geoTransform is the name of transform over the geo types in Spark, which owns
        // transform as its higher-order array function
        String trip = "tgeompointFromText('SRID=4326;[Point(4.35 50.85)@2020-01-01, "
                + "Point(2.35 48.85)@2020-01-02]')";
        assertEquals(3035, scalar("SELECT SRID(geoTransform(" + trip + ", 3035))"));
        assertEquals(2, scalar("SELECT numInstants(geoTransform(" + trip + ", 3035))"));
        // the coordinates MobilityDB answers for transform(trip, 3035)
        String text = (String) scalar("SELECT asText(geoTransform(" + trip + ", 3035), 6)");
        assertTrue(text.contains("POINT(3923550.150776 3097410.482363)"), text);
        assertTrue(text.contains("POINT(3760536.822902 2888771.02095)"), text);
    }

    @Test
    void aTemporalPointOverlapsTheExpandedBoxOfAnother() {
        // stboxOverlaps is the function of && between a temporal point and a box
        String a = tgeompoint("[Point(0 0)@2020-01-01, Point(0 10)@2020-01-02]");
        String b = tgeompoint("[Point(5 0)@2020-01-01, Point(5 10)@2020-01-02]");
        assertEquals(true, scalar("SELECT stboxOverlaps(" + a + ", expandSpace(" + b + ", 6.0))"));
        assertEquals(false, scalar("SELECT stboxOverlaps(" + a + ", expandSpace(" + b + ", 4.0))"));    }

    @Test
    void timeValuesCrossAsSparkTypes() {
        assertEquals(Duration.ofHours(48), scalar("SELECT duration(" + tfloat + ")"));
        assertEquals(Instant.parse("2020-01-01T00:00:00Z"),
                scalar("SELECT startTimestamp(" + tfloat + ")"));
        assertEquals(Instant.parse("2020-01-02T00:00:00Z"),
                scalar("SELECT startTimestamp(shiftTime(" + tfloat + ", INTERVAL '1' DAY))"));
        assertEquals(1, scalar("SELECT numInstants(atTime(" + tfloat
                + ", TIMESTAMP '2020-01-01 00:00:00'))"));
    }

    @Test
    void constructorsTakeSparkScalars() {
        String inst = "tfloat(CAST(1.5 AS DOUBLE), TIMESTAMP '2020-01-01 00:00:00')";
        assertEquals(1, scalar("SELECT numInstants(" + inst + ")"));
        assertEquals(1.5, scalar("SELECT startValue(" + inst + ")"));
        assertEquals(Instant.parse("2020-01-01T00:00:00Z"), scalar("SELECT startTimestamp(" + inst + ")"));
    }

    @Test
    void textConstructorsAndOutput() {
        String box = (String) scalar(
                "SELECT asText(tboxFromText('TBOXFLOAT XT([1, 2],[2020-01-01, 2020-01-02])'))");
        assertTrue(box.startsWith("TBOXFLOAT XT([1, 2]"), box);
        assertEquals(true, scalar("SELECT spanOverlaps(floatspanFromText('[1, 3]'), floatspanFromText('[2, 4]'))"));
    }

    @Test
    void anArgumentLeftToItsNullDefaultIsWhatTheWrapperPasses() {
        // tintSeqSetGaps without maxdist splits on time alone (the wrapper's -1.0), and
        // without maxt either it splits on nothing (the wrapper's NULL)
        String instants = "array(tintFromText('1@2020-01-01'), tintFromText('2@2020-01-02'), "
                + "tintFromText('3@2020-01-05'))";
        assertEquals(2, scalar("SELECT numSequences(tintSeqSetGaps(" + instants
                + ", INTERVAL '1' DAY))"));
        assertEquals(1, scalar("SELECT numSequences(tintSeqSetGaps(" + instants + "))"));
        // tfloatSeq without an interpolation keeps the value's own (the wrapper's
        // INTERP_NONE) and makes an instant a sequence
        assertEquals("Sequence", scalar("SELECT tempSubtype(tfloatSeq("
                + "tfloatFromText('1@2020-01-01')))"));
    }

    @Test
    void anOmittedInterpolationIsTheOneOfTheType() {
        // appendInstant and the sequence set constructors without an interpolation take the
        // one the temporal type supports: linear for a tfloat, step for a tint. A linear
        // sequence drops an instant on the line of its neighbours, a step one keeps it.
        String tfloat = "tfloatFromText('[1@2020-01-01, 2@2020-01-02]')";
        String tint = "tintFromText('[1@2020-01-01, 2@2020-01-02]')";
        assertEquals(3, scalar("SELECT numInstants(appendInstant(" + tfloat
                + ", tfloatFromText('5@2020-01-03')))"));
        assertEquals(2, scalar("SELECT numInstants(appendInstant(" + tfloat
                + ", tfloatFromText('3@2020-01-03')))"));
        assertEquals(3, scalar("SELECT numInstants(appendInstant(" + tint
                + ", tintFromText('3@2020-01-03')))"));
        assertEquals("Linear", scalar("SELECT interp(appendInstant(" + tfloat
                + ", tfloatFromText('5@2020-01-03')))"));
        assertEquals("Step", scalar("SELECT interp(appendInstant(" + tint
                + ", tintFromText('3@2020-01-03')))"));
        // a gap of more than a day between instants starts a new sequence
        assertEquals(2, scalar("SELECT numSequences(tintSeqSetGaps(array("
                + "tintFromText('1@2020-01-01'), tintFromText('2@2020-01-02'), "
                + "tintFromText('3@2020-01-05')), INTERVAL '1' DAY, CAST(100.0 AS DOUBLE)))"));
    }

    @Test
    void arraysCrossAsSparkArrays() {
        assertEquals("{1, 2, 3}", scalar("SELECT asText(setMake(array(3, 1, 2)))"));
        assertEquals(Instant.parse("2020-01-01T00:00:00Z"), scalar("SELECT startValue(setMake(array("
                + "TIMESTAMP '2020-01-02 00:00:00', TIMESTAMP '2020-01-01 00:00:00')))"));
        String origin = tgeompoint("[Point(0 0)@2020-01-01, Point(0 0)@2020-01-02]");
        String far = tgeompoint("[Point(3 4)@2020-01-01, Point(3 4)@2020-01-02]");
        String near = tgeompoint("[Point(0 1)@2020-01-01, Point(0 1)@2020-01-02]");
        assertEquals(5.0, scalar("SELECT minDistance(array(" + origin + "), array(" + far + "))"));
        assertEquals(1.0, scalar("SELECT minDistance(array(" + origin + "), array(" + far + ", "
                + near + "))"));
        assertThrows(Exception.class,
                () -> scalar("SELECT asText(setMake(array(1, CAST(NULL AS INT))))"));
        // An array of fixed-size values reaches MEOS as the contiguous C array it reads
        assertEquals("{[1, 3), [5, 7)}", scalar("SELECT asText(spanset(array("
                + "intspanFromText('[1, 3)'), intspanFromText('[5, 7)'))))"));
        assertEquals(2, scalar("SELECT numValues(setMake(array(npointFromText('NPoint(1, 0.5)'), "
                + "npointFromText('NPoint(2, 0.3)'), npointFromText('NPoint(1, 0.5)'))))"));
        assertEquals(2, scalar("SELECT numValues(setMake(array(cbufferFromText('Cbuffer(Point(1 1), 0.5)'), "
                + "cbufferFromText('Cbuffer(Point(2 2), 1)'))))"));
    }

    @Test
    void occurrencesOfATemplateAtItsOrigins() {
        // The origin of a service day is noon minus twelve hours in its zone: in Europe/Zurich the
        // day of the spring change starts at 23:00 on the clock of the day before, 22:00 UTC
        assertEquals(1774735200L, ((Number) scalar("SELECT unix_seconds(startValue(origins("
                + "datesetFromText('{2026-03-29}'), 'Europe/Zurich')))")).longValue());
        String trip = "tintFromText('[1@2026-01-14 23:30:00+00, 2@2026-01-15 00:30:00+00]')";
        String ref = "TIMESTAMP '2026-01-14 23:00:00'";
        String origins = "tstzsetFromText('{2026-01-14 23:00:00+00, 2026-01-15 23:00:00+00, "
                + "2026-01-16 23:00:00+00}')";
        // The occurrence at the next origin starts at the same distance from it: 23:30 UTC
        assertEquals(1768519800L, ((Number) scalar("SELECT unix_seconds(startTimestamp(occurrence("
                + trip + ", " + ref + ", TIMESTAMP '2026-01-15 23:00:00')))")).longValue());
        // A period ending at the first instant of the second occurrence meets it when closed only
        assertEquals(1, ((Number) scalar("SELECT numValues(occurrenceOrigins(" + trip + ", " + ref
                + ", " + origins + ", tstzspanFromText('[2026-01-15 23:00:00+00, "
                + "2026-01-15 23:30:00+00]')))")).intValue());
        assertEquals(null, scalar("SELECT occurrenceOrigins(" + trip + ", " + ref + ", " + origins
                + ", tstzspanFromText('[2026-01-15 23:00:00+00, 2026-01-15 23:30:00+00)'))"));
        // The occurrences meeting a day: those of the first two origins, with their origins
        List<Row> occ = spark.sql("SELECT inline(occurrences(" + trip + ", " + ref + ", " + origins
                + ", tstzspanFromText('[2026-01-15 00:00:00+00, 2026-01-16 00:00:00+00]')))")
                .collectAsList();
        assertEquals(2, occ.size());
    }

    @Test
    void setReturningRowsUnfoldThroughExplode() {
        // A set-returning function answers its rows as an array, which explode and inline unfold.
        List<Row> elems = spark.sql("SELECT explode(setUnnest(setMake(array(3, 1, 2))))").collectAsList();
        assertEquals(List.of(1, 2, 3), elems.stream().map(r -> r.get(0)).toList());
        // temporalUnnest of a tint: one row per distinct value, with the time it holds that value
        List<Row> values = spark.sql("SELECT inline(temporalUnnest(" + tint + "))").collectAsList();
        assertEquals(List.of(1, 2), values.stream().map(r -> (Integer) r.get(0)).sorted().toList());
        // timeSplit by a day from the first instant: the fragments of the two days and the
        // instant on the last border
        assertEquals(3, spark.sql("SELECT inline(timeSplit(" + tint + ", INTERVAL '1' DAY, "
                + "TIMESTAMP '2020-01-01 00:00:00'))").collectAsList().size());
        // eDwithinPairs: the index pairs, 1-based, of the trips ever within the distance
        String origin = tgeompoint("[Point(0 0)@2020-01-01, Point(0 0)@2020-01-02]");
        String far = tgeompoint("[Point(3 4)@2020-01-01, Point(3 4)@2020-01-02]");
        String near = tgeompoint("[Point(0 1)@2020-01-01, Point(0 1)@2020-01-02]");
        List<Row> pairs = spark.sql("SELECT inline(eDwithinPairs(array(" + origin + "), array(" + far
                + ", " + near + "), CAST(2.0 AS DOUBLE)))").collectAsList();
        assertEquals(1, pairs.size());
        assertEquals(1, pairs.get(0).get(0));
        assertEquals(2, pairs.get(0).get(1));
    }

    /** The rows a query answers as text, the binary values within them included. */
    private static String text(String expression) {
        return (String) scalar("SELECT to_json(struct(" + expression + "))");
    }

    /**
     * A call leaving out the time origin answers the one stating the Monday 2000-01-03, the
     * origin of a width of days: '-infinity', the default of the signature in MobilityDB, which
     * reaches MEOS as it is, no Spark timestamp or date stating it.
     */
    @Test
    void aCallLeavingOutTheTimeOriginTakesTheOneOfItsWidth() {
        String ts = "TIMESTAMP '2001-06-13 00:00:00'";
        String origin = "TIMESTAMP '2000-01-03 00:00:00'";
        String week = "INTERVAL '7' DAY";
        assertEquals("{2@2020-01-02 00:00:00+00}", scalar(
                "SELECT asText(tsample(tfloatFromText('[1@2020-01-01 00:00:00+00, "
                + "3@2020-01-03 00:00:00+00]'), INTERVAL '2' DAY))"));
        assertEquals("[2001-06-11 00:00:00+00, 2001-06-18 00:00:00+00)",
                scalar("SELECT asText(getBin(" + ts + ", " + week + "))"));
        assertEquals("[2001-06-11, 2001-06-18)",
                scalar("SELECT asText(getBin(DATE '2001-06-13', " + week + "))"));
        String box = "stboxFromText('STBOX XT(((1,1),(3,3)),[2020-01-01 00:00:00+00,2020-01-09 00:00:00+00])')";
        String tbox = "tboxFromText('TBOXFLOAT XT([1,3],[2020-01-01 00:00:00+00,2020-01-09 00:00:00+00])')";
        String days = "tfloatFromText('[1@2020-01-01, 20@2020-01-20]')";
        String trip = tgeompoint("[Point(0 0)@2020-01-01, Point(9 9)@2020-01-20]");
        for (String call : new String[] {
                "tsample(" + days + ", " + week, "tprecision(" + days + ", " + week,
                "tprecision(" + ts + ", " + week, "timeBins(" + tint + ", " + week,
                "bins(tstzspanFromText('[2020-01-01, 2020-01-20]'), " + week,
                "timeSplit(" + tint + ", " + week, "timeSplit(" + trip + ", " + week,
                "timeBoxes(" + days + ", " + week, "timeBoxes(" + trip + ", " + week,
                "timeTiles(" + box + ", " + week, "timeTiles(" + tbox + ", " + week,
                "getStboxTimeTile(" + ts + ", " + week, "getTBoxTimeTile(" + ts + ", " + week}) {
            assertNotEquals("{}", text(call + ")"), call);
            assertEquals(text(call + ", " + origin + ")"), text(call + ")"), call);
        }
        for (String[] call : new String[][] {
                {"valueTimeSplit(" + days + ", CAST(1 AS DOUBLE), " + week, "CAST(0 AS DOUBLE)"},
                {"valueTimeBoxes(" + days + ", CAST(1 AS DOUBLE), " + week, "CAST(0 AS DOUBLE)"},
                {"valueTimeTiles(" + tbox + ", CAST(1 AS DOUBLE), " + week, "CAST(0 AS DOUBLE)"}}) {
            assertNotEquals("{}", text(call[0] + ")"), call[0]);
            assertEquals(text(call[0] + ", " + call[1] + ", " + origin + ")"), text(call[0] + ")"), call[0]);
        }
        assertEquals(text("bins(datespanFromText('[2020-01-01, 2020-01-20]'), " + week
                + ", DATE '2000-01-03')"),
                text("bins(datespanFromText('[2020-01-01, 2020-01-20]'), " + week + ")"));
    }

    /**
     * The text of an aggregate over typed values, each value in a partition of its own, so the
     * transition runs in every partition and the combine joins the partial states the shuffle
     * carries between them; mirrors GeneratedSurfaceTest's aggregate over binary values.
     */
    private static String aggregate(String agg, String in, String... values) {
        StringBuilder rows = new StringBuilder();
        for (String v : values) {
            rows.append(rows.length() == 0 ? "" : ", ").append("('").append(v).append("')");
        }
        return (String) scalar("SELECT asText(" + agg + "(v)) FROM (SELECT /*+ REPARTITION("
                + values.length + ") */ " + in + "(s) AS v FROM VALUES " + rows + " AS t(s))");
    }

    @Test
    void temporalAggregatesAnswerWhatMobilityDBAnswers() {
        // The values and the expected texts of GeneratedSurfaceTest, what MobilityDB answers for
        // the same aggregate over the same values with the time zone set to UTC.
        String[] tints = {"[1@2001-01-01 00:00:00+00, 2@2001-01-03 00:00:00+00]", "[3@2001-01-02 00:00:00+00, 4@2001-01-04 00:00:00+00]",
                          "[5@2001-01-03 00:00:00+00, 5@2001-01-05 00:00:00+00]"};
        assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, "
            + "3@2001-01-03 00:00:00+00], (2@2001-01-03 00:00:00+00, 2@2001-01-04 00:00:00+00], "
            + "(1@2001-01-04 00:00:00+00, 1@2001-01-05 00:00:00+00]}",
            aggregate("tCount", "tintFromText", tints));
        assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-03 00:00:00+00], "
            + "(3@2001-01-03 00:00:00+00, 4@2001-01-04 00:00:00+00], "
            + "(5@2001-01-04 00:00:00+00, 5@2001-01-05 00:00:00+00]}",
            aggregate("tMinAgg", "tintFromText", tints));
        assertEquals("{[1@2001-01-01 00:00:00+00, 3@2001-01-02 00:00:00+00, "
            + "5@2001-01-03 00:00:00+00, 5@2001-01-05 00:00:00+00]}",
            aggregate("tMaxAgg", "tintFromText", tints));
        assertEquals("{[1@2001-01-01 00:00:00+00, 4@2001-01-02 00:00:00+00, "
            + "10@2001-01-03 00:00:00+00], (8@2001-01-03 00:00:00+00, 9@2001-01-04 00:00:00+00], "
            + "(5@2001-01-04 00:00:00+00, 5@2001-01-05 00:00:00+00]}",
            aggregate("tSum", "tintFromText", tints));
        assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00], "
            + "[3@2001-01-03 00:00:00+00, 4@2001-01-04 00:00:00+00], "
            + "[5@2001-01-05 00:00:00+00, 6@2001-01-06 00:00:00+00]}",
            aggregate("mergeAgg", "tintFromText", "[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00]",
                      "[3@2001-01-03 00:00:00+00, 4@2001-01-04 00:00:00+00]", "[5@2001-01-05 00:00:00+00, 6@2001-01-06 00:00:00+00]"));
        String[] tbools = {"[true@2001-01-01 00:00:00+00, false@2001-01-03 00:00:00+00]",
                           "[true@2001-01-02 00:00:00+00, true@2001-01-04 00:00:00+00]"};
        assertEquals("{[t@2001-01-01 00:00:00+00, f@2001-01-03 00:00:00+00], "
            + "(t@2001-01-03 00:00:00+00, t@2001-01-04 00:00:00+00]}",
            aggregate("tAndAgg", "tboolFromText", tbools));
        assertEquals("{[t@2001-01-01 00:00:00+00, t@2001-01-04 00:00:00+00]}",
            aggregate("tOrAgg", "tboolFromText", tbools));
        // the result is a typed value the surface reads on: an int over the tint tCount answers
        assertEquals("tint", type("SELECT tCount(" + tint + ")"));
        assertEquals(3, scalar("SELECT maxValue(tCount(v)) FROM (SELECT /*+ REPARTITION(3) */ "
            + "tintFromText(s) AS v FROM VALUES ('" + String.join("'), ('", tints) + "') AS t(s))"));
    }

    @Test
    void aggregatesOfEveryStateAnswerWhatMobilityDBAnswers() {
        // What MobilityDB answers for the same aggregate over the same values with the time zone
        // set to UTC, each value in a partition of its own, so every partial state crosses the
        // shuffle: the skip list of tAvg and tCentroid as the bytes taggstate_serialize writes,
        // the set and span set of the unions as setstate_serialize and spansetstate_serialize
        // write them, and the box of extent as its WKB.
        assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00), "
            + "[2.5@2001-01-02 00:00:00+00, 3.5@2001-01-03 00:00:00+00], "
            + "(4@2001-01-03 00:00:00+00, 5@2001-01-04 00:00:00+00]}",
            aggregate("tAvg", "tfloatFromText", "[1@2001-01-01 00:00:00+00, 3@2001-01-03 00:00:00+00]",
                      "[3@2001-01-02 00:00:00+00, 5@2001-01-04 00:00:00+00]"));
        assertEquals("{[POINT(1 0)@2001-01-01 00:00:00+00, POINT(3 2)@2001-01-03 00:00:00+00]}",
            aggregate("tCentroid", "tgeompointFromText",
                      "[Point(0 0)@2001-01-01 00:00:00+00, Point(2 2)@2001-01-03 00:00:00+00]",
                      "[Point(2 0)@2001-01-01 00:00:00+00, Point(4 2)@2001-01-03 00:00:00+00]"));
        assertEquals("{1, 2, 3, 5}", aggregate("setUnionAgg", "intsetFromText", "{1, 3}", "{2, 3, 5}"));
        assertEquals("{[1, 5), [7, 8)}",
            aggregate("spanUnionAgg", "intspanFromText", "[1, 3)", "[2, 5)", "[7, 8)"));
        assertEquals("STBOX X((0,1),(2,4))",
            aggregate("extent", "stboxFromText", "STBOX X((1,1),(2,2))", "STBOX X((0,3),(1,4))"));
        assertEquals("TBOXFLOAT XT([1, 5],[2001-01-01 00:00:00+00, 2001-01-04 00:00:00+00])",
            aggregate("extent", "tfloatFromText", "[1@2001-01-01 00:00:00+00, 3@2001-01-03 00:00:00+00]",
                      "[3@2001-01-02 00:00:00+00, 5@2001-01-04 00:00:00+00]"));
    }

    /** The text of a window aggregate over the values and a window of one day, each value in a
     * partition of its own, as #aggregate reads an aggregate of one argument. */
    private static String windowAggregate(String agg, String in, String... values) {
        StringBuilder rows = new StringBuilder();
        for (String v : values) {
            rows.append(rows.length() == 0 ? "" : ", ").append("('").append(v).append("')");
        }
        return (String) scalar("SELECT asText(" + agg + "(v, INTERVAL '1' DAY)) FROM (SELECT /*+ REPARTITION("
                + values.length + ") */ " + in + "(s) AS v FROM VALUES " + rows + " AS t(s))");
    }

    @Test
    void windowAggregatesAnswerWhatMobilityDBAnswers() {
        // What MobilityDB answers for the same window aggregate over the same values and a window
        // of one day with the time zone set to UTC, each value in a partition of its own, so the
        // interval reaches the transition of every partition and the combine joins their states.
        String[] tints = {"[1@2001-01-01 00:00:00+00, 2@2001-01-03 00:00:00+00]",
                          "[3@2001-01-02 00:00:00+00, 4@2001-01-04 00:00:00+00]"};
        assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, 3@2001-01-03 00:00:00+00, "
            + "3@2001-01-04 00:00:00+00], (2@2001-01-04 00:00:00+00, 1@2001-01-05 00:00:00+00]}",
            windowAggregate("wCount", "tintFromText", tints));
        assertEquals("{[1@2001-01-01 00:00:00+00, 3@2001-01-02 00:00:00+00, 4@2001-01-04 00:00:00+00, "
            + "4@2001-01-05 00:00:00+00]}",
            windowAggregate("wMax", "tintFromText", tints));
        assertEquals("Interp=Step;{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, "
            + "3@2001-01-04 00:00:00+00], (3.5@2001-01-04 00:00:00+00, 4@2001-01-05 00:00:00+00]}",
            windowAggregate("wAvgAgg", "tintFromText", tints));
        assertEquals("{[1@2001-01-01 00:00:00+00, 1@2001-01-02 00:00:00+00], "
            + "[3@2001-01-03 00:00:00+00, 3@2001-01-04 00:00:00+00]}",
            windowAggregate("wSum", "tfloatFromText", "{1@2001-01-01 00:00:00+00, 3@2001-01-03 00:00:00+00}"));
    }

    /** The text of an append aggregate over the values, given out of time order, and the further
     * arguments, each value in a partition of its own, the query stating the order of the rows by
     * their start timestamp through the window the aggregate runs over, since a grouped call in
     * Spark states none, as #windowAggregate reads a window aggregate. */
    private static String appendAggregate(String agg, String in, String args, String... values) {
        StringBuilder rows = new StringBuilder();
        for (String v : values) {
            rows.append(rows.length() == 0 ? "" : ", ").append("('").append(v).append("')");
        }
        return (String) scalar("SELECT asText(" + agg + "(v" + args + ") OVER (ORDER BY startTimestamp(v) "
                + "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) FROM (SELECT /*+ REPARTITION("
                + values.length + ") */ " + in + "(s) AS v FROM VALUES " + rows + " AS t(s)) LIMIT 1");
    }

    @Test
    void appendAggregatesAnswerWhatMobilityDBAnswersOrderedByTime() {
        // What MobilityDB answers for the same aggregate over the same values ordered by their
        // start timestamp, with the time zone set to UTC; the values come in another order, each
        // in a partition of its own, and the query states their order, as a MobilityDB caller
        // writes appendInstant(v ORDER BY startTimestamp(v)): the aggregate folds the rows in the
        // order it receives them.
        assertEquals("[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, 3@2001-01-03 00:00:00+00]",
            appendAggregate("appendInstantAgg", "tintFromText", "",
                "3@2001-01-03 00:00:00+00", "1@2001-01-01 00:00:00+00", "2@2001-01-02 00:00:00+00"));
        assertEquals("{1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, 3@2001-01-03 00:00:00+00}",
            appendAggregate("appendInstantAgg", "tfloatFromText", ", 'discrete'",
                "3@2001-01-03 00:00:00+00", "1@2001-01-01 00:00:00+00", "2@2001-01-02 00:00:00+00"));
        assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00], [5@2001-01-03 00:00:00+00], "
            + "[6@2001-01-05 00:00:00+00]}",
            appendAggregate("appendInstantAgg", "tfloatFromText", ", 'linear', 1.5, INTERVAL '1' DAY",
                "6@2001-01-05 00:00:00+00", "1@2001-01-01 00:00:00+00", "5@2001-01-03 00:00:00+00",
                "2@2001-01-02 00:00:00+00"));
        assertEquals("{[t@2001-01-01 00:00:00+00, f@2001-01-02 00:00:00+00], [f@2001-01-05 00:00:00+00]}",
            appendAggregate("appendInstantAgg", "tboolFromText", ", 'step', INTERVAL '1' DAY",
                "f@2001-01-05 00:00:00+00", "t@2001-01-01 00:00:00+00", "f@2001-01-02 00:00:00+00"));
        assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00], "
            + "[2@2001-01-03 00:00:00+00, 2@2001-01-04 00:00:00+00], "
            + "[3@2001-01-05 00:00:00+00, 4@2001-01-06 00:00:00+00]}",
            appendAggregate("appendSequenceAgg", "tintFromText", "",
                "[3@2001-01-05 00:00:00+00, 4@2001-01-06 00:00:00+00]",
                "[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00]",
                "[2@2001-01-03 00:00:00+00, 2@2001-01-04 00:00:00+00]"));
        // Two values at one timestamp are refused, as MobilityDB refuses them in any order.
        Exception e = assertThrows(Exception.class, () -> appendAggregate("appendInstantAgg",
            "tintFromText", "", "1@2001-01-01 00:00:00+00", "2@2001-01-01 00:00:00+00"));
        assertTrue(String.valueOf(rootMessage(e)).contains("different value at their common timestamp"),
            String.valueOf(rootMessage(e)));
    }

    /** The text of an aggregate over the SQL literals given, each in a partition of its own, so
     * the combine joins the partial states, as #aggregate reads one over typed values. */
    private static String baseAggregate(String agg, String... values) {
        StringBuilder rows = new StringBuilder();
        for (String v : values) {
            rows.append(rows.length() == 0 ? "" : ", ").append("(").append(v).append(")");
        }
        return (String) scalar("SELECT asText(" + agg + "(v)) FROM (SELECT /*+ REPARTITION("
                + values.length + ") */ v FROM VALUES " + rows + " AS t(v))");
    }

    @Test
    void baseValueAggregatesAnswerWhatMobilityDBAnswers() {
        // What MobilityDB answers for the same aggregate over the same values with the time zone
        // set to UTC.
        assertEquals("{1, 2, 3}", baseAggregate("setUnionAgg", "3", "1", "2", "1"));
        assertEquals("{10, 20, 30}", baseAggregate("setUnionAgg",
            "CAST(30 AS BIGINT)", "CAST(10 AS BIGINT)", "CAST(20 AS BIGINT)"));
        assertEquals("{1.5, 2.5}", baseAggregate("setUnionAgg",
            "CAST(2.5 AS DOUBLE)", "CAST(1.5 AS DOUBLE)", "CAST(2.5 AS DOUBLE)"));
        assertEquals("{\"a\", \"b\"}", baseAggregate("setUnionAgg", "'b'", "'a'", "'b'"));
        assertEquals("{2001-01-01, 2001-01-03}", baseAggregate("setUnionAgg",
            "DATE '2001-01-03'", "DATE '2001-01-01'"));
        assertEquals("{\"2001-01-01 00:00:00+00\", \"2001-01-03 00:00:00+00\"}",
            baseAggregate("setUnionAgg", "TIMESTAMP '2001-01-03 00:00:00'", "TIMESTAMP '2001-01-01 00:00:00'"));
        assertEquals("[1, 4)", baseAggregate("extent", "3", "1", "2"));
        assertEquals("[10, 31)", baseAggregate("extent", "CAST(30 AS BIGINT)", "CAST(10 AS BIGINT)"));
        assertEquals("[1.5, 2.5]", baseAggregate("extent", "CAST(2.5 AS DOUBLE)", "CAST(1.5 AS DOUBLE)"));
        assertEquals("[2001-01-01, 2001-01-04)", baseAggregate("extent",
            "DATE '2001-01-03'", "DATE '2001-01-01'"));
        assertEquals("[2001-01-01 00:00:00+00, 2001-01-03 00:00:00+00]", baseAggregate("extent",
            "TIMESTAMP '2001-01-03 00:00:00'", "TIMESTAMP '2001-01-01 00:00:00'"));
        assertEquals("{1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00}", baseAggregate("tCount",
            "TIMESTAMP '2001-01-02 00:00:00'", "TIMESTAMP '2001-01-01 00:00:00'",
            "TIMESTAMP '2001-01-02 00:00:00'"));
    }

    private static String rootMessage(Throwable e) {
        while (e.getCause() != null) {
            e = e.getCause();
        }
        return e.getMessage();
    }

    @Test
    void peakCountOverMergedPieces() {
        // The pieces of one trip are merged first, so the count counts trips, not pieces: two
        // trips overlap on the second day, one of them stored as two pieces.
        String rows = String.join(", ",
            "(1, '[Point(0 0)@2020-01-01 00:00:00+00, Point(1 1)@2020-01-02 00:00:00+00]')",
            "(1, '[Point(1 1)@2020-01-03 00:00:00+00, Point(2 2)@2020-01-04 00:00:00+00]')",
            "(2, '[Point(5 5)@2020-01-02 00:00:00+00, Point(6 6)@2020-01-03 00:00:00+00]')");
        assertEquals(2, scalar("SELECT maxValue(tCount(g)) FROM (SELECT k, mergeAgg(g) AS g FROM "
            + "(SELECT k, tgeompointFromText(s) AS g FROM VALUES " + rows + " AS t(k, s)) GROUP BY k)"));
        assertEquals(1, scalar("SELECT maxValue(tCount(g)) FROM (SELECT k, mergeAgg(g) AS g FROM "
            + "(SELECT k, tgeompointFromText(s) AS g FROM VALUES " + rows + " AS t(k, s)) "
            + "WHERE k = 1 GROUP BY k)"));
    }

    @Test
    void aRasterDerivedByArithmeticIsReadAlongATrip() {
        // A 3x3 32BF depth raster in SRID 4326 holding 10, 20, 30 / 40, 50, 60 / 70, 80, 90,
        // as PostGIS's ST_AsHexWKB writes it.
        String depth = "rasterFromHexWKB('0100000100000000000000F03F000000000000F0BF0000000000000000"
            + "000000000000084000000000000000000000000000000000E6100000030003000A000000000000204100"
            + "00A0410000F04100002042000048420000704200008C420000A0420000B442')";
        String trip = "tgeompointFromText('SRID=4326;[POINT(0.5 2.5)@2001-01-01, "
            + "POINT(2.5 2.5)@2001-01-02, POINT(0.5 0.5)@2001-01-03]')";
        // The clearance of a vessel of draught 8.5, as MobilityDB answers rasterValue(trip,
        // depth - 8.5) in its raster regression test.
        assertEquals("Interp=Step;{[1.5@2001-01-01 00:00:00+00, 11.5@2001-01-01 06:00:00+00, "
            + "21.5@2001-01-01 18:00:00+00, 51.5@2001-01-02 06:00:00+00], "
            + "(41.5@2001-01-02 06:00:00+00, 71.5@2001-01-02 18:00:00+00], "
            + "(61.5@2001-01-02 18:00:00+00, 61.5@2001-01-03 00:00:00+00]}",
            scalar("SELECT asText(rasterValue(" + trip + ", rasterSub(" + depth + ", 8.5)))"));
        String read = (String) scalar("SELECT asText(rasterValue(" + trip + ", " + depth + "))");
        assertEquals(read, scalar("SELECT asText(rasterValue(" + trip + ", rasterDiv(rasterAdd("
            + depth + ", " + depth + "), 2.0)))"));
        assertEquals(read, scalar("SELECT asText(rasterValue(" + trip + ", rasterDiv(rasterMul("
            + depth + ", " + depth + "), " + depth + ")))"));
    }

    @Test
    void aRasterIsBuiltFromItsPixelsAndItsGrid() {
        // A 2x2 16BSI band in SRID 3857 holding 1, -2 / 300, -32768 with nodata -1, its pixels
        // row by row and little-endian.
        String grid = "raster(X'0100FEFF2C010080', 2, 2, 0.0, 2.0, 1.0, -1.0, 0.0, 0.0, 3857, "
            + "'16BSI', -1.0)";
        assertArrayEquals(new byte[] {1, 0, (byte) 0xFE, (byte) 0xFF, 0x2C, 1, 0, (byte) 0x80},
            (byte[]) scalar("SELECT rasterPixels(" + grid + ", 1)"));
        assertEquals("int16", scalar("SELECT rasterBandPixelType(" + grid + ", 1)"));
        assertEquals(-1.0, scalar("SELECT rasterBandNoDataValue(" + grid + ", 1)"));
        assertEquals(3857, scalar("SELECT SRID(" + grid + ")"));
        assertEquals(scalar("SELECT rasterAsHexWKB(" + grid + ", 'NDR')"),
            scalar("SELECT rasterAsHexWKB(raster(rasterPixels(" + grid + ", 1), 2, 2, 0.0, 2.0, "
                + "1.0, -1.0, 0.0, 0.0, 3857, rasterBandPixelType(" + grid + ", 1), "
                + "rasterBandNoDataValue(" + grid + ", 1)), 'NDR')"));
        // The depth raster of aRasterDerivedByArithmeticIsReadAlongATrip, which states no nodata
        // value, rebuilt from what its accessors read.
        String depth = "rasterFromHexWKB('0100000100000000000000F03F000000000000F0BF0000000000000000"
            + "000000000000084000000000000000000000000000000000E6100000030003000A000000000000204100"
            + "00A0410000F04100002042000048420000704200008C420000A0420000B442')";
        assertEquals(scalar("SELECT rasterAsHexWKB(" + depth + ", 'NDR')"),
            scalar("SELECT rasterAsHexWKB(raster(rasterPixels(" + depth + ", 1), rasterWidth("
                + depth + "), rasterHeight(" + depth + "), upperLeftX(" + depth + "), upperLeftY("
                + depth + "), scaleX(" + depth + "), scaleY(" + depth + "), skewX(" + depth
                + "), skewY(" + depth + "), SRID(" + depth + "), rasterBandPixelType(" + depth
                + ", 1)), 'NDR')"));
        // A 4BUI band stores a byte per pixel and reads as uint8, so it is rebuilt as an 8BUI
        // band of the same bytes.
        String nibbles = "raster(X'01020F00', 2, 2, 0.0, 2.0, 1.0, -1.0, 0.0, 0.0, 3857, '4BUI')";
        assertEquals("uint8", scalar("SELECT rasterBandPixelType(" + nibbles + ", 1)"));
        String rebuilt = "raster(rasterPixels(" + nibbles + ", 1), 2, 2, 0.0, 2.0, 1.0, -1.0, 0.0, "
            + "0.0, 3857, rasterBandPixelType(" + nibbles + ", 1))";
        assertArrayEquals(new byte[] {1, 2, 15, 0},
            (byte[]) scalar("SELECT rasterPixels(" + rebuilt + ", 1)"));
        // A band of an initial value added to an empty raster, and the band of another raster.
        String empty = "makeEmptyRaster(2, 2, 0.0, 2.0, 1.0, -1.0, 0.0, 0.0, 3857)";
        String sevens = "addBand(" + empty + ", 1, '8BUI', 7.0)";
        assertArrayEquals(new byte[] {7, 7, 7, 7},
            (byte[]) scalar("SELECT rasterPixels(" + sevens + ", 1)"));
        assertEquals(2, scalar("SELECT numBands(addBand(" + sevens + ", " + sevens + "))"));
        assertEquals(-9999.0, scalar("SELECT rasterBandNoDataValue(addBand(" + empty
            + ", 1, '32BF', 0.0, -9999.0), 1)"));
    }

    @Test
    void theRowsAndTheValuesOfARasterAreTheOnesMobilityDBAnswers() {
        // The rasters of MobilityDB's raster regression test, each a 32BF band with nodata
        // -9999 built from its pixels, row by row and little-endian, and the answers it states.
        // Three regions and a nodata pixel: 1, 1, 2 / 1, 2, 2 / 3, 3, nodata.
        String regions = "raster(X'0000803F0000803F000000400000803F00000040000000400000404000004040"
            + "003C1CC6', 3, 3, 0.0, 3.0, 1.0, -1.0, 0.0, 0.0, 4326, '32BF', -9999.0)";
        Row polygons = spark.sql("SELECT count(*), sum(val), sum(area(geom)) FROM (SELECT inline("
            + "dumpAsPolygons(" + regions + ")))").collectAsList().get(0);
        assertEquals(3L, polygons.get(0));
        assertEquals(6.0, polygons.get(1));
        assertEquals(8.0, polygons.get(2));
        assertEquals(4, scalar("SELECT size(dumpAsPolygons(" + regions + ", 1, false))"));
        // 1.24, 1.26, nodata / 2, 2, 2 / 3, 1.24, 2: the values 2 and 7 searched.
        String counts = "raster(X'52B89E3FAE47A13F003C1CC60000004000000040000000400000404052B89E3F"
            + "00000040', 3, 3, 0.0, 3.0, 1.0, -1.0, 0.0, 0.0, 4326, '32BF', -9999.0)";
        List<Row> searched = spark.sql("SELECT value, count FROM (SELECT inline(valueCount(" + counts
            + ", 1, true, array(CAST(2 AS DOUBLE), CAST(7 AS DOUBLE)), CAST(0 AS DOUBLE)))) "
            + "ORDER BY value").collectAsList();
        assertEquals(2, searched.size());
        assertEquals(2.0, searched.get(0).get(0));
        assertEquals(4, searched.get(0).get(1));
        assertEquals(7.0, searched.get(1).get(0));
        assertEquals(0, searched.get(1).get(1));
        // A 3x2 raster over 2x1 pixels from (10, 20) in SRID 3857: 1.5, nodata, 3 / 4, 5, 6.
        String pixels = "raster(X'0000C03F003C1CC600004040000080400000A0400000C040', 3, 2, 10.0, 20.0, "
            + "2.0, -1.0, 0.0, 0.0, 3857, '32BF', -9999.0)";
        List<Row> points = spark.sql("SELECT asHexEWKB(geom), val, x, y FROM (SELECT inline("
            + "pixelAsPoints(" + pixels + "))) ORDER BY y, x").collectAsList();
        assertEquals(5, points.size());
        assertEquals("0101000020110F000000000000000024400000000000003440",
            ((String) points.get(0).get(0)).toUpperCase());
        assertEquals(1.5, points.get(0).get(1));
        assertEquals(List.of(1, 1), List.of(points.get(0).get(2), points.get(0).get(3)));
        assertEquals(6.0, points.get(4).get(1));
        assertEquals(List.of(3, 2), List.of(points.get(4).get(2), points.get(4).get(3)));
        // {{1.5,NULL,3},{4,5,6}}, and {{1.5,-9999,3},{4,5,6}} with the nodata pixels kept.
        String values = "dumpValues(" + pixels + ", 1)";
        assertEquals(2, scalar("SELECT size(" + values + ")"));
        assertEquals(3, scalar("SELECT size(element_at(" + values + ", 1))"));
        assertEquals(true, scalar("SELECT element_at(element_at(" + values + ", 1), 2) IS NULL"));
        assertEquals(1.5, scalar("SELECT element_at(element_at(" + values + ", 1), 1)"));
        assertEquals(6.0, scalar("SELECT element_at(element_at(" + values + ", 2), 3)"));
        assertEquals(-9999.0, scalar("SELECT element_at(element_at(dumpValues(" + pixels
            + ", 1, false), 1), 2)"));
    }

    @Test
    void anArrayOfTextsOrOfCellsCrossesAsTheCArrayMeosReads() {
        // MobilityDB answers 1, true and false over this document and these keys, and sorts
        // the set of the two cells, 8a1fa4418c6ffff first
        String doc = "jsonbFromText('{\"a\":{\"b\":1},\"c\":2}')";
        assertEquals("1", scalar("SELECT asText(jsonbExtractPath(" + doc + ", array('a', 'b')))"));
        assertEquals(true, scalar("SELECT jsonbExistsAny(" + doc + ", array('b', 'c'))"));
        assertEquals(false, scalar("SELECT jsonbExistsAll(" + doc + ", array('b', 'c'))"));
        String cells = "setMake(array(h3indexFromText('8a1fa44192affff'), "
            + "h3indexFromText('8a1fa4418c6ffff')))";
        assertEquals(2, scalar("SELECT numValues(" + cells + ")"));
        assertEquals("8a1fa4418c6ffff",
            scalar("SELECT asText(element_at(getValues(" + cells + "), 1))"));
    }

    @Test
    void anArrayAsLongAsItsInputAnswersOneValuePerInputValue() {
        // MobilityDB rounds the two values to 1.2 and 5.7, one per value of the array
        String rounded = "floatRound(array(tfloatFromText('1.234@2020-01-01'), "
            + "tfloatFromText('5.678@2020-01-02')), 1)";
        assertEquals(2, scalar("SELECT size(" + rounded + ")"));
        assertEquals(5.7, scalar("SELECT startValue(element_at(" + rounded + ", 2))"));
    }
}
