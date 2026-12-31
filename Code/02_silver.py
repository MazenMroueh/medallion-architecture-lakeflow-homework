# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import sys,json
sys.path.insert(0,'/Workspace/Users/mazen_mroueh@outlook.com/golden_cross')
from common import *
from pyspark.sql import functions as F
for name,default in [('catalog','main'),('schema','default'),('prefix','gc_mazen_01'),('batch_id','')]: dbutils.widgets.text(name,default)
catalog,schema,prefix,batch_id=[dbutils.widgets.get(x) for x in ['catalog','schema','prefix','batch_id']]
if not batch_id: raise ValueError('batch_id required')
bronze=qualified(catalog,schema,prefix,'bronze'); silver=qualified(catalog,schema,prefix,'silver'); quarantine=qualified(catalog,schema,prefix,'quarantine')
raw=spark.table(bronze).filter(F.col('batch_id')==batch_id)
if raw.limit(1).count()==0: raise ValueError('Batch not found: '+batch_id)
accepted,rejected,warnings=validate(raw)
# Replace only this batch's quarantine partition, including an empty result.
q=rejected.withColumn('batch_id',F.lit(batch_id))
if not spark.catalog.tableExists(quarantine):
    q.write.format('delta').mode('overwrite').partitionBy('batch_id').saveAsTable(quarantine)
else:
    spark.sql(f"DELETE FROM {quarantine} WHERE batch_id = '{batch_id}'")
    q.write.format('delta').mode('append').saveAsTable(quarantine)
# Create a constrained table with the exact business key; merge keeps replay idempotent.
if not spark.catalog.tableExists(silver):
    accepted.limit(0).write.format('delta').mode('overwrite').saveAsTable(silver)
    spark.sql(f'ALTER TABLE {silver} ADD CONSTRAINT positive_prices CHECK (open > 0 AND high > 0 AND low > 0 AND close > 0)')
    spark.sql(f'ALTER TABLE {silver} ADD CONSTRAINT nonnegative_whole_volume CHECK (volume >= 0 AND volume = FLOOR(volume))')
    spark.sql(f'ALTER TABLE {silver} ADD CONSTRAINT valid_ohlc CHECK (high >= open AND high >= close AND high >= low AND low <= open AND low <= close AND low <= high)')
condition=' AND '.join([f't.{k} = s.{k}' for k in KEY])
DeltaTable.forName(spark,silver).alias('t').merge(accepted.alias('s'),condition).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
result={'batch_id':batch_id,'accepted':accepted.count(),'rejected':rejected.count(),'zero_volume':warnings,'reasons':{r['reason']:r['count'] for r in rejected.groupBy('reason').count().collect()}}
print('SILVER_RESULT:',json.dumps(result,sort_keys=True))
dbutils.notebook.exit(json.dumps(result))
