package com.apmosys.kubernetes.util;

import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.*;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.json.JsonData;
import co.elastic.clients.util.NamedValue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class EsQueryService {
    public static Aggregation dateHistrogram(String interval, Instant start, Instant end, Map<String,Aggregation> subaggregation){
        return Aggregation.of(a-> a.dateHistogram(dh->dh.field("@timestamp")
                        .fixedInterval(fi->fi.time(interval))
                        .timeZone(CommonUtils.TIME_ZONE)
                        .extendedBounds(eb->eb.min(FieldDateMath.of(f->f.expr(start.toString())))
                                .max(FieldDateMath.of(f->f.expr(end.toString())))))
                .aggregations(subaggregation)
        );
    }

    public static Query nodeQuery(String hostName, Instant start, Instant end, String ...datasets){
        return Query.of(q->q.bool(b->b.filter(hostFilter(hostName))
                .filter(datasetFilter(datasets))
                .filter(timerangeFilter(start,end)))
        );
    }

    public static Query nodeQuery(String hostName, Instant start, Instant end, List<String> namespace, List<String> pods, String ...datasets){
        return Query.of(q->q.bool(b->b.filter(hostFilter(hostName))
                .filter(datasetFilter(datasets))
                .filter(timerangeFilter(start,end)))
        );
    }

    public  static Query hostFilter(String hostName){
        return Query.of(q->q.bool(b->b.filter(f->f
                .term(t->t.field("host.name").value(hostName)))));

    }

    public  static Query nodeilter(String hostName){
        return Query.of(q->q.bool(b->b.filter(f->f
                .term(t->t.field("host.name").value(hostName)))));

    }


    /** data_stream.dataset is a keyword: term / terms is cheaper than match_phrase and lets Elasticsearch skip shards. */
    public  static Query datasetFilter(String ...datasets){
        if(datasets.length==1){
            return Query.of(q->q.term(t->t.field("data_stream.dataset").value(datasets[0])));
        }
        List<FieldValue> values = Arrays.stream(datasets).map(d -> FieldValue.of(d)).toList();
        return Query.of(q->q.terms(t->t.field("data_stream.dataset").terms(tf->tf.value(values))));
    }

    public static Query timerangeFilter(Instant start, Instant end){
        return Query.of(q->q.bool(b->b.filter(f->f.range(r->r
                .field("@timestamp")
                .gte(JsonData.of(start.toString()))
                .lte(JsonData.of(end.toString()))
                .format("strict_date_optional_time")
        ))));
    }

    public static Aggregation max(String field){
        return Aggregation.of(a->a.max(m->m.field(field)));
    }

    public static Aggregation min(String field){
        return Aggregation.of(a->a.min(m->m.field(field)));
    }

    public static Aggregation avg(String field){
        return Aggregation.of(a->a.avg(x->x.field(field)));
    }

    public static Aggregation termsByKey(String field, int size, Map<String, Aggregation> subAggregations){
        return Aggregation.of(a->a.terms(t->t.field(field).size(size).order(List.of(NamedValue.of("_key", SortOrder.Asc))))
                .aggregations(subAggregations));
    }

    public static Aggregation terms(String field, int size, Map<String, Aggregation> subAggregations){
        return Aggregation.of(a->a.terms(t->t.field(field).size(size)).aggregations(subAggregations));
    }

    public static Aggregation cardinality(String field){
        return Aggregation.of(a->a.cardinality(x->x.field(field)));
    }

    public static Aggregation topMetric(String field) {

        return Aggregation.of(a -> a
                .filter(f -> f.exists(e -> e.field(field)))
                .aggregations("metric", m -> m.topMetrics(tm -> tm
                        .metrics(mm -> mm.field(field))
                        .size(1)
                        .sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc))))));
    }


    public static Query podQuery(String hostName, Instant start, Instant end, String dataset, List<String> namespaces, List<String> pods){

        Query namespaceFilter = termsFilter( "kubernetes.namespace",namespaces);
        Query podsFilter = termsFilter("kubernetes.pod.name", pods);

        return Query.of(
                q->q.bool(b-> {
                    b.filter(hostFilter(hostName))
                            .filter(datasetFilter(dataset))
                            .filter(timerangeFilter(start, end));
                    if(namespaceFilter!=null){
                        b.filter(namespaceFilter);
                    }
                    if(podsFilter!=null){
                        b.filter(podsFilter);
                    }
                    return b;
                }));
    }

    public static Query namespaceQuery(String hostName, Instant start, Instant end, String dataset, List<String> namespaces){

        Query namespaceFilter = termsFilter( "kubernetes.namespace",namespaces);

        return Query.of(
                q->q.bool(b-> {
                    b.filter(hostFilter(hostName))
                            .filter(datasetFilter(dataset))
                            .filter(timerangeFilter(start, end));
                    if(namespaceFilter!=null){
                        b.filter(namespaceFilter);
                    }

                    return b;
                }));
    }


    public static Query termsFilter(String field, List<String> values){

        if(values==null){
            return null;
        }
        List<FieldValue> temp = values.stream().filter(v-> v!= null && !v.isBlank()).map((v-> FieldValue.of(v.trim()))).toList();

        if(temp.isEmpty()){
            return null;
        }

        return Query.of(q->q.terms(t->t.field(field).terms(tf->tf.value(temp))));

    }

    public static Object extractMetric(StringTermsBucket bucket, String aggName) {
        FilterAggregate filterAgg = bucket.aggregations().get(aggName).filter();
        TopMetricsAggregate topMetrics = filterAgg.aggregations().get("metric").topMetrics();
        if (topMetrics.top().isEmpty()) {
            return null;
        }
        FieldValue value = topMetrics.top().get(0).metrics().values().iterator().next();
        if (value.isString()) {
            return value.stringValue();
        }
        if (value.isBoolean()) {
            return value.booleanValue();
        }
        if (value.isLong()) {
            return value.longValue();
        }
        if (value.isDouble()) {
            return round2(value.doubleValue());
        }
        return null;
    }

    public static Aggregation dateHistrogram(String interval, Instant start, Instant end){
        return Aggregation.of(a-> a.dateHistogram(dh->dh.field("@timestamp")
                .fixedInterval(fi->fi.time(interval))
                .timeZone(CommonUtils.TIME_ZONE)
                .extendedBounds(eb->eb.min(FieldDateMath.of(f->f.expr(start.toString())))
                        .max(FieldDateMath.of(f->f.expr(end.toString())))))
        );
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    public static Query namespaceQuery(String hostName,Instant start, Instant end,String namespace,String ...datasets){
        return Query.of(q->q.bool(b->b.filter(hostFilter(hostName))
                .filter(datasetFilter(datasets))
                .filter(timerangeFilter(start, end))
                .filter(namespaceFilter(namespace))
        ));
    }

    public  static Query namespaceFilter(String namespace){
        return Query.of(q->q.bool(b->b.filter(f->f
                .term(t->t.field("kubernetes.namespace").value(namespace)))));

    }

    public static String calculateAge(Object createdObj) {
        if (createdObj == null) return "N/A";
        try {
            // Handles ISO-8601 strings ("2026-05-14T17:07:23.000Z") or epoch millis
            Instant created = (createdObj instanceof Number)
                    ? Instant.ofEpochMilli(((Number) createdObj).longValue())
                    : Instant.parse(createdObj.toString());
            long days = ChronoUnit.DAYS.between(created, Instant.now());
            return Math.max(0, days) + " d";
        } catch (Exception e) {
            return "N/A";
        }
    }


}

