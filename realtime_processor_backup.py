import json
import time
import redis
from kafka import KafkaConsumer
from datetime import datetime
from collections import defaultdict

r = redis.Redis(host='localhost', port=6379, decode_responses=True)

consumer = KafkaConsumer(
    'test',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='latest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("开始实时消费 Kafka 数据...")

window = []
total_gmv = 0.0
total_orders = 0
product_count = defaultdict(int)
last_order = None

while True:
    msg = consumer.poll(timeout_ms=1000)
    
    for topic_partition, messages in msg.items():
        for message in messages:
            order = message.value
            window.append(order['amount'])
            total_gmv += order['amount']
            total_orders += 1
            product_count[order['product']] += 1
            last_order = order
            print(f"收到订单: {order['product']} ¥{order['amount']}")
    
    if len(window) > 0:
        gmv = sum(window)
        count = len(window)
        
        r.set('gmv_last_5s', gmv)
        r.set('order_count_last_5s', count)
        r.set('total_gmv', total_gmv)
        r.set('total_orders', total_orders)
        r.set('last_update', datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
        
        # 保存商品统计
        r.set('products', json.dumps(dict(product_count)))
        
        # 保存最新订单
        if last_order:
            r.set('last_order', json.dumps(last_order))
        
        print(f"✅ [窗口统计] 最近5秒 GMV: ¥{gmv:.2f}, 订单数: {count}")
        window = []
    
    time.sleep(1)
