import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = ['iPhone 15', '华为Mate 60', '小米14', 'AirPods Pro', '充电宝', '蓝牙耳机', '机械键盘', '鼠标']

print("开始发送数据到 Kafka...")
while True:
    order = {
        'order_id': random.randint(10000, 99999),
        'user_id': random.randint(1, 1000),
        'product': random.choice(products),
        'amount': round(random.uniform(10, 9999), 2),
        'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    }
    producer.send('test', value=order)
    print(f"已发送: {order}")
    time.sleep(1)
