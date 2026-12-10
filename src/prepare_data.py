import argparse
import time
from pyspark.sql import SparkSession

SCHEMA = ('page_id_from LONG, page_title_from STRING, '
          'page_id_to LONG, page_title_to STRING')


def convert(spark, source, output, partitions):
    start = time.perf_counter()
    # Le gzip ne peut être lu que par une tâche. On le lit une seule fois,
    # puis on écrit plusieurs fichiers Parquet pour les calculs suivants.
    raw = (spark.read.option('header', True).option('sep', '\t')
           .option('quote', '').option('mode', 'FAILFAST')
           .option('enforceSchema', False).schema(SCHEMA).csv(source))
    raw.repartition(partitions).write.mode('error').parquet(output)
    print(f'Conversion gzip -> Parquet : {time.perf_counter() - start:.2f} s', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--partitions', type=int, default=96)
    args = parser.parse_args()
    if args.partitions < 2:
        parser.error('Il faut au moins deux partitions.')
    spark = SparkSession.builder.appName('Prepare-Wikipedia').getOrCreate()
    try:
        convert(spark, args.input, args.output, args.partitions)
    finally:
        spark.stop()
