"""
Cria os buckets MinIO necessários para as camadas do Medalhão (Seção 5.5).
Roda uma única vez após o MinIO estar healthy.
Uso: python scripts/criar_buckets_minio.py
"""
import os
from minio import Minio
from minio.error import S3Error

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "sentinel")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "sentinel123456")

BUCKETS = ["bronze-events", "silver-events", "gold-metrics"]


def main():
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_USER,
        secret_key=MINIO_PASSWORD,
        secure=False,
    )

    for bucket in BUCKETS:
        try:
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)
                print(f"Bucket criado: {bucket}")
            else:
                print(f"Bucket já existe: {bucket}")
        except S3Error as e:
            print(f"ERRO ao criar bucket '{bucket}': {e}")

    print("\nBuckets configurados:")
    for b in client.list_buckets():
        print(f"  - {b.name}")


if __name__ == "__main__":
    main()
