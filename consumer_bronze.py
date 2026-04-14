import json
import time
import os
from datetime import datetime
from kafka import KafkaConsumer
import pandas as pd

def main():
    # Criar diretório se não existir
    os.makedirs('data/bronze/airports', exist_ok=True)

    # Configurar consumer
    consumer = KafkaConsumer(
        'airports_raw',
        bootstrap_servers=['localhost:9092'],
        group_id='bronze-consumer-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        auto_offset_reset='earliest',
        enable_auto_commit=False  # Commit manual após gravar
    )

    batch_duration = 30  # segundos
    messages = []

    while True:
        start_time = time.time()
        messages = []

        # Coletar mensagens por 30s
        while time.time() - start_time < batch_duration:
            message = consumer.poll(timeout_ms=1000)
            if message:
                for topic_partition, records in message.items():
                    for record in records:
                        messages.append(record.value)

        if messages:
            # Converter para DataFrame
            df = pd.DataFrame(messages)

            # Adicionar colunas de particionamento
            now = datetime.now()
            df['ingestion_date'] = now.strftime('%Y-%m-%d')
            df['ingestion_hour'] = now.strftime('%H')

            # Gravar em Parquet particionado
            output_path = f"data/bronze/airports/ingestion_date={df['ingestion_date'].iloc[0]}/ingestion_hour={df['ingestion_hour'].iloc[0]}"
            os.makedirs(output_path, exist_ok=True)
            df.to_parquet(f"{output_path}/data.parquet", index=False)

            # Commit após gravar
            consumer.commit()
            print(f"Batch gravado: {len(messages)} mensagens")

if __name__ == "__main__":
    main()