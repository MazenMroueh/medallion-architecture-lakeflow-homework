# Databricks notebook source
import sys
sys.path.insert(0,'/Workspace/Users/mazen_mroueh@outlook.com/golden_cross')
from common import *
for name,default in [('catalog','main'),('schema','default'),('prefix','gc_mazen_01')]: dbutils.widgets.text(name,default)
catalog,schema,prefix=[dbutils.widgets.get(x) for x in ['catalog','schema','prefix']]
silver=qualified(catalog,schema,prefix,'silver')
df=spark.table(silver).filter("source = 'pubmarks' AND bar_interval = '1d' AND symbol IN ('AAPL','MSFT','NVDA')")
monthly(df).write.format('delta').mode('overwrite').option('overwriteSchema','true').saveAsTable(qualified(catalog,schema,prefix,'gold_monthly'))
crossovers(df).write.format('delta').mode('overwrite').option('overwriteSchema','true').saveAsTable(qualified(catalog,schema,prefix,'gold_crossovers'))
print('GOLD_MONTHS:',spark.table(qualified(catalog,schema,prefix,'gold_monthly')).count(),'CROSSOVERS:',spark.table(qualified(catalog,schema,prefix,'gold_crossovers')).count())
