import json
import time
import redis
from kafka import KafkaConsumer
from datetime import datetime, timedelta
from collections import defaultdict, deque

# ============================================================
# 自己实现的滑动窗口计数器（这就是你的创新点！）
# ============================================================
class SlidingWindowCounter:
    """
    滑动窗口计数器
    用"时间桶"的方式存储每一秒的数据，滑动删除过期数据
    参考了 Flink 窗口计算的思路，但完全是自己手写的
    """
    
    def __init__(self, window_size=5):
        self.window_size = window_size          # 窗口大小（秒）
        self.buckets = {}                       # {时间戳(秒): 该秒内的订单金额列表}
        self.total_gmv = 0.0                    # 窗口内总 GMV
        self.total_count = 0                    # 窗口内总订单数
        
    def add_order(self, amount, timestamp):
        """
        添加一笔订单到窗口
        amount: 订单金额
        timestamp: 订单时间 (datetime 对象)
        """
        # 按"秒"作为桶的 key
        second_key = timestamp.strftime('%Y-%m-%d %H:%M:%S')
        
        # 如果这个秒的桶不存在，创建一个
        if second_key not in self.buckets:
            self.buckets[second_key] = []
        
        # 把金额加入桶
        self.buckets[second_key].append(amount)
        self.total_gmv += amount
        self.total_count += 1
        
        # 滑动：删除超过窗口大小的旧数据
        self._clean_old_buckets(timestamp)
    
    def _clean_old_buckets(self, current_time):
        """
        滑动删除：删除超过窗口大小的旧桶
        """
        cutoff = current_time - timedelta(seconds=self.window_size)
        cutoff_str = cutoff.strftime('%Y-%m-%d %H:%M:%S')
        
        # 找出需要删除的旧 key
        to_delete = []
        for key in self.buckets.keys():
            if key < cutoff_str:
                to_delete.append(key)
        
        # 从总和中减掉旧数据，并删除桶
        for key in to_delete:
            for amt in self.buckets[key]:
                self.total_gmv -= amt
                self.total_count -= 1
            del self.buckets[key]
    
    def get_gmv(self):
        """获取当前窗口的 GMV"""
        return self.total_gmv
    
    def get_count(self):
        """获取当前窗口的订单数"""
        return self.total_count
    
    def get_bucket_count(self):
        """获取当前窗口包含多少个秒桶（用于调试）"""
        return len(self.buckets)


# ============================================================
# 主程序
# ============================================================

# 连接 Redis
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

# 连接 Kafka
consumer = KafkaConsumer(
    'test',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='latest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("=" * 60)
print("电商实时交易处理器 (带滑动窗口算法)")
print("窗口大小: 5秒")
print("=" * 60)

# ============================================================
# 使用自己写的滑动窗口计数器
# ============================================================
counter = SlidingWindowCounter(window_size=5)

# 累计统计
total_gmv = 0.0
total_orders = 0
product_count = defaultdict(int)
last_order = None

# 记录上次统计时间，用于每5秒输出一次
last_report_time = datetime.now()

while True:
    # 从 Kafka 拉取数据
    msg = consumer.poll(timeout_ms=1000)
    
    for topic_partition, messages in msg.items():
        for message in messages:
            order = message.value
            
            # 解析时间
            order_time = datetime.strptime(order['timestamp'], '%Y-%m-%d %H:%M:%S')
            amount = order['amount']
            product = order['product']
            
            # ============================================================
            # 核心：使用自己写的滑动窗口计数器
            # ============================================================
            counter.add_order(amount, order_time)
            
            # 累计统计
            total_gmv += amount
            total_orders += 1
            product_count[product] += 1
            last_order = order
            
            print(f"收到订单: {product} ¥{amount:.2f}")
    
    # 每5秒输出一次统计结果并写入 Redis
    now = datetime.now()
    if (now - last_report_time).total_seconds() >= 5:
        # ============================================================
        # 从自己写的滑动窗口计数器读取结果
        # ============================================================
        window_gmv = counter.get_gmv()
        window_count = counter.get_count()
        bucket_count = counter.get_bucket_count()
        
        # 写入 Redis
        r.set('gmv_last_5s', window_gmv)
        r.set('order_count_last_5s', window_count)
        r.set('total_gmv', total_gmv)
        r.set('total_orders', total_orders)
        r.set('last_update', now.strftime('%Y-%m-%d %H:%M:%S'))
        r.set('products', json.dumps(dict(product_count)))
        if last_order:
            r.set('last_order', json.dumps(last_order))
        
        print("-" * 60)
        print(f"✅ [窗口统计] 最近5秒 GMV: ¥{window_gmv:.2f}, 订单数: {window_count}")
        print(f"   └─ 当前包含 {bucket_count} 个秒桶 (滑动窗口算法)")
        print(f"   └─ 累计 GMV: ¥{total_gmv:.2f}, 累计订单: {total_orders}")
        print("-" * 60)
        
        last_report_time = now
    
    time.sleep(0.1)
