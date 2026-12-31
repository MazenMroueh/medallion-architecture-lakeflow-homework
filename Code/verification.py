# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import sys,json
sys.path.insert(0,'/Workspace/Users/mazen_mroueh@outlook.com/golden_cross')
from common import *
from pyspark.sql import functions as F
from datetime import date,datetime,timedelta
for name,default in [('catalog','workspace'),('schema','default'),('prefix','gc_mazen_01'),('batch_id','7698ee77-9808-43df-a7c6-584e2f200c72')]: dbutils.widgets.text(name,default)
c,s,p,b=[dbutils.widgets.get(x) for x in ['catalog','schema','prefix','batch_id']]
assert b,'Set the saved Bronze batch_id'
T=lambda suffix:qualified(c,s,p,suffix)
for suffix in ['bronze','silver','quarantine','gold_monthly','gold_crossovers']:
    print('TABLE:',suffix); display(spark.table(T(suffix)).limit(20))
print('BRONZE BATCH'); display(spark.table(T('bronze')).filter(F.col('batch_id')==b).groupBy('symbol').count())
print('ACCEPTED BY SYMBOL'); display(spark.table(T('silver')).groupBy('symbol').agg(F.count('*').alias('accepted_sessions'),F.min('bar_date').alias('first_date'),F.max('bar_date').alias('last_date')))
print('SAMPLE DATES/VOLUMES'); display(spark.table(T('silver')).select('symbol','bar_date','volume').orderBy('symbol','bar_date').limit(30))
print('QUARANTINE REASONS'); display(spark.table(T('quarantine')).filter(F.col('batch_id')==b).groupBy('reason').count())
print('ZERO VOLUME WARNING (selected batch, after validation)'); print(validate(spark.table(T('bronze')).filter(F.col('batch_id')==b))[2])
print('MONTHLY RECONCILIATION');
source=monthly(spark.table(T('silver'))).select('source','symbol','bar_interval','month','observed_sessions','total_volume')
published=spark.table(T('gold_monthly')).select('source','symbol','bar_interval','month','observed_sessions','total_volume')
assert source.exceptAll(published).count()==0 and published.exceptAll(source).count()==0
print('Monthly metrics match'); display(published.limit(20))
print('CROSSOVERS'); display(spark.table(T('gold_crossovers')).orderBy('symbol','bar_date'))
assert spark.table(T('silver')).groupBy(*KEY).count().filter('count > 1').count()==0
# Save exact pre-replay snapshots for equality checks, avoiding lazy recomputation.
before={suffix:[tuple(row) for row in spark.table(T(suffix)).collect()] for suffix in ['silver','gold_monthly','gold_crossovers']}
qbefore=[tuple(row) for row in spark.table(T('quarantine')).filter(F.col('batch_id')==b).collect()]
args={'catalog':c,'schema':s,'prefix':p,'batch_id':b}
print('REPLAY SILVER:', dbutils.notebook.run(
    '/Users/mazen_mroueh@outlook.com/golden_cross/02_silver',
    0,
    args
))
# Replay Gold using the published Silver data
print("REPLAYING GOLD")

dbutils.notebook.run(
    '/Users/mazen_mroueh@outlook.com/golden_cross/03_gold',
    0,
    args
)

print("GOLD REPLAY COMPLETED")
for suffix,old in before.items():
    new=[tuple(row) for row in spark.table(T(suffix)).collect()]
    assert sorted(map(repr,old))==sorted(map(repr,new)),suffix+' changed after replay'
qafter=[tuple(row) for row in spark.table(T('quarantine')).filter(F.col('batch_id')==b).collect()]
assert sorted(map(repr,qbefore))==sorted(map(repr,qafter)),'Quarantine changed'
assert spark.table(T('silver')).groupBy(*KEY).count().filter('count > 1').count()==0
print('REPLAY PASS: Silver, quarantine, monthly, crossovers unchanged; no duplicate keys')
# Isolated inline Silver checks, not written to live tables.
base=datetime.utcnow()
rows=[]
for day,vol in [(date(2025,1,4),2.5),(date(2025,1,6),2.5),(date(2025,1,7),0.0)]:
    rows.append(('pubmarks','AAPL','1d',day,10.,12.,9.,11.,vol,'inline',base))
a,r,w=validate(spark.createDataFrame(rows,RAW_SCHEMA))
assert {(x.bar_date.isoformat(),x.reason) for x in r.select('bar_date','reason').collect()}=={('2025-01-04','weekend_session'),('2025-01-06','fractional_volume')}
assert a.count()==1 and w==1 and monthly(a).first().observed_sessions==1 and monthly(a).first().total_volume==0
print('INLINE SILVER PASS: weekend precedence, fractional weekday, zero-volume accepted and counted')
# Synthetic SMA test with flat first 200 bars then rising, then falling: reproducible signals.
# Generate weekdays only, so row numbers are observed sessions.
days=[]; dt=date(2023,1,2)
while len(days)<500:
    if dt.weekday()<5: days.append(dt)
    dt+=timedelta(days=1)
prices=[100.]*200+[150.]*100+[50.]*200
synthetic=spark.createDataFrame([('yahoo','AAPL','1d',day,float(price)) for day,price in zip(days,prices)],'source string,symbol string,bar_interval string,bar_date date,close double')
events=crossovers(synthetic).orderBy('bar_date').collect()
print('INLINE CROSSOVER EVENTS:',[(x.bar_date.isoformat(),x.signal_type,x.sma_50,x.sma_200) for x in events])
assert {'golden_cross','death_cross'} <= {x.signal_type for x in events}
assert all(x.bar_date>=days[200] for x in events)
# Prove every emitted event crosses using previous observed SMA values.
win=Window.partitionBy('source','symbol','bar_interval').orderBy('bar_date')
calc=synthetic.withColumn('rn',F.row_number().over(win))
for n in [50,200]: calc=calc.withColumn(f'sma_{n}',F.when(F.col('rn')>=n,F.avg('close').over(win.rowsBetween(1-n,0))))
calc=calc.withColumn('prev50',F.lag('sma_50').over(win)).withColumn('prev200',F.lag('sma_200').over(win))
for event in events:
    x=calc.filter(F.col('bar_date')==event.bar_date).first()
    print('SIGNAL_PROOF',event.signal_type,x.bar_date,x.prev50,x.prev200,x.sma_50,x.sma_200)
    assert (x.prev50<=x.prev200 and x.sma_50>x.sma_200) if event.signal_type=='golden_cross' else (x.prev50>=x.prev200 and x.sma_50<x.sma_200)
assert not any(x.bar_date in days[:200] for x in events)
assert len(events)==2,'No repeated events while remaining on same side'
print('INLINE GOLD PASS: both signals, full warmup, previous/current SMA proof, no repeated same-side signals')
