import json
import time
import redis
from kafka import KafkaConsumer
from datetime import datetime, timedelta
from collections import defaultdict
import math

# ============================================================
# 自己实现的滑动窗口计数器（支持可变窗口）
# ============================================================
class SlidingWindowCounter:
    """
    滑动窗口计数器 - 支持动态调整窗口大小
    用"时间桶"的方式存储每一秒的数据，滑动删除过期数据
    """
    
    def __init__(self, window_size=5):
        self.window_size = window_size          # 当前窗口大小（秒）
        self.buckets = {}                       # {时间戳: 该秒内的订单金额列表}
        self.total_gmv = 0.0
        self.total_count = 0
        self.history = []                       # 保存最近N个窗口的GMV，用于计算波动
    
    def set_window_size(self, new_size):
        """动态调整窗口大小"""
        if new_size < 2:
            new_size = 2
        if new_size > 20:
            new_size = 20
        old_size = self.window_size
        self.window_size = new_size
        # 窗口变大：不需要额外操作，新数据会自然积累
        # 窗口变小：需要立即清理超过新窗口大小的旧数据
        if new_size < old_size:
            self._clean_old_buckets(datetime.now())
    
    def add_order(self, amount, timestamp):
        second_key = timestamp.strftime('%Y-%m-%d %H:%M:%S')
        if second_key not in self.buckets:
            self.buckets[second_key] = []
        self.buckets[second_key].append(amount)
        self.total_gmv += amount
        self.total_count += 1
        self._clean_old_buckets(timestamp)
    
    def _clean_old_buckets(self, current_time):
        cutoff = current_time - timedelta(seconds=self.window_size)
        cutoff_str = cutoff.strftime('%Y-%m-%d %H:%M:%S')
        to_delete = [key for key in self.buckets.keys() if key < cutoff_str]
        for key in to_delete:
            for amt in self.buckets[key]:
                self.total_gmv -= amt
                self.total_count -= 1
            del self.buckets[key]
    
    def get_gmv(self):
        return self.total_gmv
    
    def get_count(self):
        return self.total_count
    
    def get_bucket_count(self):
        return len(self.buckets)
    
    def get_window_size(self):
        return self.window_size


# ============================================================
# 主程序
# ============================================================

r = redis.Redis(host='localhost', port=6379, decode_responses=True)

consumer = KafkaConsumer(
    'test',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='latest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("=" * 60)
print("电商实时交易处理器 - 自适应窗口版")
print("=" * 60)

counter = SlidingWindowCounter(window_size=5)
total_gmv = 0.0
total_orders = 0
product_count = defaultdict(int)
last_order = None
last_report_time = datetime.now()

# ============================================================
# 自适应窗口参数
# ============================================================
gmv_history = []           # 存储最近30个窗口的GMV
current_window_size = 5    # 当前窗口大小
MIN_WINDOW = 3
MAX_WINDOW = 10

while True:
    msg = consumer.poll(timeout_ms=1000)
    
    for topic_partition, messages in msg.items():
        for message in messages:
            order = message.value
            order_time = datetime.strptime(order['timestamp'], '%Y-%m-%d %H:%M:%S')
            amount = order['amount']
            product = order['product']
            
            counter.add_order(amount, order_time)
            total_gmv += amount
            total_orders += 1
            product_count[product] += 1
            last_order = order
    
    now = datetime.now()
    if (now - last_report_time).total_seconds() >= 5:
        window_gmv = counter.get_gmv()
        window_count = counter.get_count()
        bucket_count = counter.get_bucket_count()
        
        # 保存历史GMV（用于自适应窗口）
        gmv_history.append(window_gmv)
        if len(gmv_history) > 30:
            gmv_history.pop(0)
        
        # ============================================================
        # 自适应窗口算法：根据波动自动调整窗口大小
        # ============================================================
        if len(gmv_history) >= 10:
            # 计算最近10个窗口的均值和标准差
            mean_gmv = sum(gmv_history[-10:]) / len(gmv_history[-10:])
            std_gmv = 0.0
            if len(gmv_history[-10:]) > 1:
                variance = sum((x - mean_gmv) ** 2 for x in gmv_history[-10:]) / len(gmv_history[-10:])
                std_gmv = math.sqrt(variance)
            
            # 波动系数 = 标准差 / 均值
            if mean_gmv > 0:
                cv = std_gmv / mean_gmv  # 变异系数
            else:
                cv = 0
            
            # 自适应规则：
            # - 波动大（cv > 0.3）：缩窄窗口到3秒，提高灵敏度
            # - 波动小（cv < 0.1）：增大窗口到8-10秒，提高稳定性
            # - 波动适中：保持5秒
            new_size = current_window_size
            if cv > 0.3:
                new_size = max(MIN_WINDOW, current_window_size - 1)
            elif cv < 0.1 and current_window_size < MAX_WINDOW:
                new_size = min(MAX_WINDOW, current_window_size + 1)
            
            if new_size != current_window_size:
                current_window_size = new_size
                counter.set_window_size(current_window_size)
                print(f"🔄 [自适应] 波动系数={cv:.3f}, 窗口调整为 {current_window_size}秒")
        
        # ============================================================
        # 异常检测（Z-Score）
        # ============================================================
        anomaly_status = "正常"
        anomaly_color = "green"
        if len(gmv_history) >= 10:
            mean_recent = sum(gmv_history[-10:]) / len(gmv_history[-10:])
            std_recent = 0.0
            if len(gmv_history[-10:]) > 1:
                variance = sum((x - mean_recent) ** 2 for x in gmv_history[-10:]) / len(gmv_history[-10:])
                std_recent = math.sqrt(variance)
            if std_recent > 0:
                z_score = (window_gmv - mean_recent) / std_recent
                if z_score > 3.0:
                    anomaly_status = f"🔴 异常暴涨! Z={z_score:.2f}"
                    anomaly_color = "red"
                elif z_score < -3.0:
                    anomaly_status = f"🔴 异常暴跌! Z={z_score:.2f}"
                    anomaly_color = "red"
                elif z_score > 2.0:
                    anomaly_status = f"🟡 偏高 Z={z_score:.2f}"
                    anomaly_color = "yellow"
                elif z_score < -2.0:
                    anomaly_status = f"🟡 偏低 Z={z_score:.2f}"
                    anomaly_color = "yellow"
        
        # 写入Redis
        r.set('gmv_last_5s', window_gmv)
        r.set('order_count_last_5s', window_count)
        r.set('total_gmv', total_gmv)
        r.set('total_orders', total_orders)
        r.set('last_update', now.strftime('%Y-%m-%d %H:%M:%S'))
        r.set('products', json.dumps(dict(product_count)))
        r.set('current_window_size', current_window_size)
        r.set('anomaly_status', anomaly_status)
        if last_order:
            r.set('last_order', json.dumps(last_order))
        
        print("-" * 60)
        print(f"✅ [窗口统计] GMV: ¥{window_gmv:.2f}, 订单数: {window_count}")
        print(f"   └─ 窗口大小: {current_window_size}秒 | 秒桶数: {bucket_count}")
        print(f"   └─ 状态: {anomaly_status}")
        print("-" * 60)
        
        last_report_time = now
    
    time.sleep(0.1)
