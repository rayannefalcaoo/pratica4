import requests
import json
import time
from kafka import KafkaProducer

def main():
    # Baixar o dataset
    url = "https://raw.githubusercontent.com/jpatokal/openflights/master/data/airports.dat"
    response = requests.get(url)
    data = response.text.strip().split('\n')

    # Configurar producer Kafka
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    chunk_size = 25
    chunk_number = 0

    for i in range(0, len(data), chunk_size):
        chunk = data[i:i + chunk_size]
        chunk_number += 1

        for position, line in enumerate(chunk, start=1):
            fields = line.split(',')
            if len(fields) >= 14:  # Verificar se tem campos suficientes
                record = {
                    'airport_id': fields[0],
                    'name': fields[1],
                    'city': fields[2],
                    'country': fields[3],
                    'iata': fields[4],
                    'icao': fields[5],
                    'latitude': fields[6],
                    'longitude': fields[7],
                    'altitude': fields[8],
                    'timezone': fields[9],
                    'dst': fields[10],
                    'tz_database_time_zone': fields[11],
                    'type': fields[12],
                    'source': fields[13],
                    'event_time': int(time.time() * 1000),  # Timestamp em ms
                    'chunk_number': chunk_number,
                    'chunk_position': position
                }
                producer.send('airports_raw', record)
                time.sleep(0.15)  # 0.15s entre mensagens

        time.sleep(5)  # 5s entre chunks

    producer.close()
    print("Producer finalizado.")

if __name__ == "__main__":
    main()