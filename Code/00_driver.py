# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
for name,default in [('catalog','workspace'),('schema','default'),('prefix','gc_mazen_01'),('start','2023-01-01'),('end','2026-01-01')]: dbutils.widgets.text(name,default)
args={x:dbutils.widgets.get(x) for x in ['catalog','schema','prefix','start','end']}
base='/Users/mazen_mroueh@outlook.com/golden_cross/'
batch_id=dbutils.notebook.run(base+'01_bronze',0,args)
print('BRONZE_BATCH_ID:',batch_id)
import json
silver_result=json.loads(dbutils.notebook.run(base+'02_silver',0,{**args,'batch_id':batch_id}))
print('SILVER_RESULT:',silver_result)
dbutils.notebook.run(base+'03_gold',0,args)
print('PIPELINE_COMPLETE',batch_id)
