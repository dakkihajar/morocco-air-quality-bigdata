"""J2 batch : fichiers historiques -> Delta Bronze -> Delta Silver.

Les quatre jeux restent separes. Les sorties sont des snapshots reconstruisibles,
pas un historique de nouvelles collectes : overwrite atomique par table Delta.
"""

import argparse
import csv
import hashlib
import json
import os
import shutil
import sys
import zipfile
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from pyspark.sql import functions as F, types as T, Window
from delta.tables import DeltaTable

ROOT = Path(__file__).resolve().parent


# 1. Configuration Spark et Delta Lake

def create_spark(name):
    import pyspark
    # Utiliser la distribution du venv, pas une autre installation SPARK_HOME.
    os.environ['SPARK_HOME'] = str(Path(pyspark.__file__).parent)
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    from pyspark.sql import SparkSession
    from delta import configure_spark_with_delta_pip
    if version('pyspark') != '4.2.0' or version('delta-spark') != '4.5.0':
        raise RuntimeError('Utiliser les versions du fichier requirements.lock.txt')
    builder = (SparkSession.builder.master('local[2]').appName(name)
        .config('spark.driver.memory', '1g')
        .config('spark.ui.enabled', 'false')
        .config('spark.sql.shuffle.partitions', '2')
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.databricks.delta.snapshotPartitions', '2')
        .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    return spark

# 2. Preparation, inventaire et tracabilite des sources

def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()

def prepare(project):
    source_root = ROOT / 'data' / 'sources'
    archive = project / 'J1' / 'J1_Big_Data' / 'results_Jalon1.zip'
    with zipfile.ZipFile(archive) as z:
        for info in z.infolist():
            if info.is_dir():
                continue
            target = (source_root / 'J1' / info.filename).resolve()
            if not target.is_relative_to((source_root / 'J1').resolve()):
                raise ValueError('Chemin ZIP non autorise')
            payload = z.read(info)
            if not target.exists() or hashlib.sha256(target.read_bytes()).digest() != hashlib.sha256(payload).digest():
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(payload)
    for rel in ['meteo/meteo_2024_06_09.csv', 'air/air_2024_06_09.csv', 'reference/villes.csv', 'manifest.json']:
        origin = project / 'J2' / 'J2_Big_Data' / 'data' / 'bronze' / rel
        dest = source_root / 'J2' / rel
        if not dest.exists() or sha256(dest) != sha256(origin):
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(origin, dest)
    j1 = source_root / 'J1' / 'J1_OpenMeteo'
    reference = json.loads((j1 / 'reports' / 'cities.json').read_text(encoding='utf-8'))
    j2ref = list(csv.DictReader((source_root / 'J2/reference/villes.csv').open(encoding='utf-8-sig')))
    groups = [
        ('j1_weather_2021_2025', sorted((j1 / 'data/historical').glob('*_weather_2021_2025.csv')), 'weather', 'UTC', '2021-01-01', '2025-12-31', 525888),
        ('j1_air_recent', sorted((j1 / 'data/historical').glob('*_air_quality_recent.csv')), 'air', 'UTC', '2026-12-08', '2026-12-15', 2304),
        ('j2_weather_summer_2024', [source_root / 'J2/meteo/meteo_2024_06_09.csv'], 'weather', 'Africa/Casablanca', '2024-06-01', '2024-09-30', 35136),
        ('j2_air_summer_2024', [source_root / 'J2/air/air_2024_06_09.csv'], 'air', 'Africa/Casablanca', '2024-06-01', '2024-09-30', 35136),
    ]
    datasets = []
    for name, files, kind, tz, start, end, expected in groups:
        if len(files) != (12 if name.startswith('j1') else 1):
            raise ValueError(f'Nombre de fichiers inattendu : {name}')
        entries = []
        for file in files:
            with file.open(encoding='utf-8-sig', newline='') as stream:
                reader = csv.reader(stream)
                header = next(reader)
                count = sum(1 for _ in reader)
            entries.append({'path': str(file), 'file_name': file.name, 'sha256': sha256(file), 'rows': count, 'columns': header})
        if sum(x['rows'] for x in entries) != expected:
            raise ValueError(f'Volumetrie source inattendue : {name}')
        if any(x['columns'] != entries[0]['columns'] for x in entries):
            raise ValueError(f'Schemas CSV differents : {name}')
        batch = hashlib.sha256(json.dumps([(x['file_name'], x['sha256']) for x in entries]).encode()).hexdigest()
        datasets.append({'dataset_id': name, 'kind': kind, 'source_timezone': tz, 'start_date': start,
            'end_date': end, 'expected_rows': expected, 'batch_id': batch, 'files': entries})
    report = {'archive': str(archive), 'archive_sha256': sha256(archive), 'datasets': datasets,
        'raw_json_files_preserved': len(list((j1 / 'data/raw').glob('*.json'))),
        'city_reference_j1': reference, 'query_locations_j2': j2ref}
    (ROOT / 'reports').mkdir(exist_ok=True)
    (ROOT / 'reports/source_inventory.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    return report

# 3. Ingestion Bronze et preparation Silver

# Bornes techniques de qualite, sans signification sanitaire ou reglementaire.

BOUNDS = {
    'temperature_2m': (-80, 65), 'apparent_temperature': (-100, 85),
    'relative_humidity_2m': (0, 100), 'precipitation': (0, 500),
    'wind_speed_10m': (0, 500), 'wind_direction_10m': (0, 360),
    'surface_pressure': (300, 1100),
}

def save_delta(frame, path):
    frame.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').save(path.as_posix())

def bronze(spark, ds):
    fields = ds['files'][0]['columns']
    schema = T.StructType([T.StructField(c, T.StringType(), True) for c in fields])
    raw = (spark.read.option('header', True).option('mode', 'FAILFAST').schema(schema)
        .csv([Path(x['path']).as_posix() for x in ds['files']])
        .withColumn('_file_name', F.regexp_extract(F.url_decode(F.input_file_name()), r'([^/]+)$', 1)))
    meta = spark.createDataFrame([(x['file_name'], x['path'], x['sha256']) for x in ds['files']],
        '_file_name string, source_file string, source_file_sha256 string')
    result = (raw.join(F.broadcast(meta), '_file_name', 'left').drop('_file_name')
        .withColumn('dataset_id', F.lit(ds['dataset_id']))
        .withColumn('batch_id', F.lit(ds['batch_id']))
        .withColumn('ingested_at_utc', F.current_timestamp())
        .withColumn('ingestion_mode', F.lit('batch_snapshot'))
        .withColumn('source_timezone', F.lit(ds['source_timezone'])))
    target = ROOT / 'data/lakehouse/bronze' / ds['dataset_id']
    save_delta(result, target)
    loaded = spark.read.format('delta').load(target.as_posix())
    count = loaded.count()
    if count != ds['expected_rows'] or loaded.filter(F.col('source_file_sha256').isNull()).limit(1).count():
        raise ValueError(f'Validation Bronze echouee : {ds["dataset_id"]}')
    return loaded, count

def silver(spark, raw, ds, inventory):
    measures = [x for x in ds['files'][0]['columns'] if x not in ('time', 'city', 'region')]
    geo = []
    query = {r['city']: r for r in inventory['query_locations_j2']}
    for r in inventory['city_reference_j1']:
        q = query[r['city']] if ds['dataset_id'].startswith('j2') else r
        geo.append((r['city'], r['region'], float(r['latitude']), float(r['longitude']),
                    float(q['latitude']), float(q['longitude'])))
    ref = spark.createDataFrame(geo, 'city string, reference_region string, reference_latitude double, reference_longitude double, query_latitude double, query_longitude double')
    typed = raw.withColumn('city_source', F.col('city')).withColumn('city', F.trim('city'))
    if 'region' in typed.columns:
        typed = typed.withColumnRenamed('region', 'region_source')
    typed = (typed.withColumn('time_source', F.col('time'))
        .withColumn('timestamp_utc', F.to_utc_timestamp(F.try_to_timestamp('time', F.lit("yyyy-MM-dd'T'HH:mm")), ds['source_timezone']))
        .drop('time').join(F.broadcast(ref), 'city', 'left'))
    reasons = [F.when(F.col('timestamp_utc').isNull(), F.lit('invalid_timestamp')),
               F.when(F.col('reference_region').isNull(), F.lit('unknown_city')),
               F.when(~F.col('time_source').between(ds['start_date']+'T00:00', ds['end_date']+'T23:00'), F.lit('outside_period'))]
    for m in measures:
        typed = typed.withColumn(m, F.expr(f'try_cast(`{m}` as double)'))
        reasons.append(F.when(F.col(m).isNull() | F.isnan(m) | (F.abs(F.col(m)) == float('inf')), F.lit('missing_or_invalid_'+m)))
        if m in BOUNDS:
            lo, hi = BOUNDS[m]
            reasons.append(F.when(~F.col(m).between(lo, hi), F.lit('out_of_range_'+m)))
        elif ds['kind'] == 'air':
            reasons.append(F.when(F.col(m) < 0, F.lit('negative_'+m)))
    typed = typed.withColumn('quality_errors', F.concat_ws('|', *reasons)).cache()
    invalid = typed.filter(F.col('quality_errors') != '')
    invalid_count = invalid.count()
    valid = typed.filter(F.col('quality_errors') == '')
    # Supprimer uniquement les copies identiques. Un conflit de mesures sur une
    # meme cle provoque un echec, au lieu de choisir silencieusement une valeur.
    business = ['city', 'timestamp_utc'] + measures
    distinct = valid.dropDuplicates(business)
    duplicate_count = valid.count() - distinct.count()
    if distinct.groupBy('city', 'timestamp_utc').count().filter('count > 1').limit(1).count():
        raise ValueError(f'Observations contradictoires : {ds["dataset_id"]}')
    clean = distinct.withColumn('date_utc', F.to_date('timestamp_utc')).drop('quality_errors')
    silver_path = ROOT / 'data/lakehouse/silver' / ds['dataset_id']
    reject_path = ROOT / 'data/lakehouse/quarantine' / ds['dataset_id']
    save_delta(invalid, reject_path)
    save_delta(clean, silver_path)
    typed.unpersist()
    # Verification sur les donnees relues, pas seulement sur les DataFrames avant ecriture.
    loaded = spark.read.format('delta').load(silver_path.as_posix())
    # Formater dans Spark en UTC : la conversion Python des timestamps collectes
    # peut appliquer le fuseau Windows du driver aux datetime naifs.
    fmt = "yyyy-MM-dd'T'HH:mm:ss'Z'"
    stats = loaded.groupBy('city').agg(F.count('*').alias('rows'),
        F.date_format(F.min('timestamp_utc'), fmt).alias('first_utc'),
        F.date_format(F.max('timestamp_utc'), fmt).alias('last_utc')).collect()
    count = sum(r['rows'] for r in stats)
    gap = (loaded.select('city', 'timestamp_utc')
        .withColumn('previous', F.lag('timestamp_utc').over(Window.partitionBy('city').orderBy('timestamp_utc')))
        .filter(F.col('previous').isNotNull() & ((F.col('timestamp_utc').cast('long') - F.col('previous').cast('long')) != 3600)).count())
    expected_per_city = ds['expected_rows'] // 12
    endpoints = spark.range(1).select(
        F.date_format(F.to_utc_timestamp(F.to_timestamp(F.lit(ds['start_date']+'T00:00'), "yyyy-MM-dd'T'HH:mm"), ds['source_timezone']), fmt).alias('first'),
        F.date_format(F.to_utc_timestamp(F.to_timestamp(F.lit(ds['end_date']+'T23:00'), "yyyy-MM-dd'T'HH:mm"), ds['source_timezone']), fmt).alias('last')).first()
    passed = (count + invalid_count + duplicate_count == ds['expected_rows']
        and len(stats) == 12 and all(r['rows'] == expected_per_city for r in stats)
        and all(r['first_utc'] == endpoints['first'] and r['last_utc'] == endpoints['last'] for r in stats)
        and gap == 0 and invalid_count == 0 and duplicate_count == 0)
    result = {'dataset_id': ds['dataset_id'], 'batch_id': ds['batch_id'], 'bronze_rows': ds['expected_rows'],
        'silver_rows': count, 'quarantine_rows': invalid_count, 'exact_duplicates_removed': duplicate_count,
        'cities': len(stats), 'non_hourly_steps': gap, 'status': 'PASS' if passed else 'REVIEW_REQUIRED',
        'silver_schema': loaded.schema.jsonValue(),
        'coverage': [r.asDict() for r in stats],
        'delta_version': DeltaTable.forPath(spark, silver_path.as_posix()).history(1).first()['version']}
    return result

# 4. Execution du pipeline et generation des bilans

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project-dir', type=Path, default=ROOT.parents[1])
    parser.add_argument('--dataset', help='Un seul dataset_id, sinon les quatre jeux')
    parser.add_argument('--inventory-only', action='store_true')
    args = parser.parse_args()
    inventory = prepare(args.project_dir.resolve())
    if args.inventory_only:
        print('Inventaire ecrit dans reports/source_inventory.json', flush=True)
        return
    datasets = [d for d in inventory['datasets'] if args.dataset is None or d['dataset_id'] == args.dataset]
    if not datasets:
        parser.error('dataset_id inconnu')
    spark = create_spark('J2-Bronze-Silver')
    report = {'started_at_utc': datetime.now(timezone.utc).isoformat(), 'datasets': []}
    try:
        for ds in datasets:
            print('START', ds['dataset_id'], flush=True)
            raw, count = bronze(spark, ds)
            result = silver(spark, raw, ds, inventory)
            report['datasets'].append(result)
            print(ds['dataset_id'], result['status'], result['silver_rows'], 'lignes Silver', flush=True)
            (ROOT / 'reports' / f'{ds["dataset_id"]}.json').write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
        report['finished_at_utc'] = datetime.now(timezone.utc).isoformat()
        report['status'] = 'PASS' if all(x['status'] == 'PASS' for x in report['datasets']) else 'REVIEW_REQUIRED'
        (ROOT / 'reports' / 'batch_latest.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
        if report['status'] != 'PASS':
            raise RuntimeError('Consulter les controles : REVIEW_REQUIRED')
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
