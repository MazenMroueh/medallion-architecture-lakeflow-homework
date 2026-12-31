from pyspark.sql import functions as F, Window
from pyspark.sql.types import *
from delta.tables import DeltaTable
import re

KEY = ['source','symbol','bar_interval','bar_date']
RAW_SCHEMA = StructType([StructField('source',StringType()),StructField('symbol',StringType()),StructField('bar_interval',StringType()),StructField('bar_date',DateType()),StructField('open',DoubleType()),StructField('high',DoubleType()),StructField('low',DoubleType()),StructField('close',DoubleType()),StructField('volume',DoubleType()),StructField('batch_id',StringType()),StructField('ingested_at',TimestampType())])

def qualified(catalog,schema,prefix,suffix):
    for value in (catalog,schema,prefix):
        if not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*',value): raise ValueError('Unsafe identifier: '+value)
    return f'`{catalog}`.`{schema}`.`{prefix}_{suffix}`'

def validate(df):
    # Exact duplicates collapse before any validation. One rejection reason per row.
    df=df.dropDuplicates(RAW_SCHEMA.fieldNames())
    finite=lambda c: F.col(c).isNotNull() & ~F.isnan(F.col(c)) & (F.abs(F.col(c)) < F.lit(float('inf')))
    baseline=(F.col('source')=='pubmarks') & F.col('symbol').isin('AAPL','MSFT','NVDA') & (F.col('bar_interval')=='1d') & F.col('bar_date').isNotNull()
    for c in ['open','high','low','close','volume']: baseline=baseline & finite(c)
    baseline=baseline & (F.col('open')>0) & (F.col('high')>0) & (F.col('low')>0) & (F.col('close')>0) & (F.col('volume')>=0) & (F.col('high')>=F.greatest('open','close','low')) & (F.col('low')<=F.least('open','close','high'))
    df=df.withColumn('reason',F.when(~baseline,'invalid_bar').when(F.dayofweek('bar_date').isin(1,7),'weekend_session').when(F.col('volume')!=F.floor('volume'),'fractional_volume'))
    candidates=df.filter(F.col('reason').isNull())
    # Conflicting valid versions of the same key are all quarantined.
    conflicts=candidates.groupBy(*KEY).count().filter('count > 1').select(*KEY).withColumn('_conflict',F.lit(True))
    tagged=candidates.join(conflicts,KEY,'left').withColumn('reason',F.when(F.col('_conflict').isNotNull(),'conflicting_bar')).drop('_conflict')
    rejects=df.filter(F.col('reason').isNotNull()).unionByName(tagged.filter(F.col('reason').isNotNull()))
    accepted=tagged.filter(F.col('reason').isNull()).drop('reason')
    warning=accepted.filter(F.col('volume')==0).count()
    return accepted,rejects,warning

def monthly(df):
    return (df.withColumn('month',F.trunc('bar_date','month')).groupBy('source','symbol','bar_interval','month')
      .agg(F.count('*').alias('observed_sessions'),F.sum('volume').alias('total_volume'),F.avg('close').alias('average_close')))

def crossovers(df):
    w=Window.partitionBy('source','symbol','bar_interval').orderBy('bar_date')
    result=df.select(*KEY,'close').withColumn('rn',F.row_number().over(w))
    for n in (50,200):
        frame=w.rowsBetween(-(n-1),0)
        result=result.withColumn(f'sma_{n}',F.when(F.col('rn')>=n,F.avg('close').over(frame)))
    result=result.withColumn('prev_50',F.lag('sma_50').over(w)).withColumn('prev_200',F.lag('sma_200').over(w))
    gold=(F.col('prev_50')<=F.col('prev_200')) & (F.col('sma_50')>F.col('sma_200'))
    death=(F.col('prev_50')>=F.col('prev_200')) & (F.col('sma_50')<F.col('sma_200'))
    return result.withColumn('signal_type',F.when(gold,'golden_cross').when(death,'death_cross')).filter(F.col('signal_type').isNotNull()).select(*KEY,'sma_50','sma_200','signal_type')
