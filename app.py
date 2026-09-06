from flask import Flask, render_template_string, jsonify
import redis
import json

app = Flask(__name__)
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

HTML = '''
<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>电商实时监控大屏</title>
    <script src="https://cdn.jsdelivr.net/npm/echarts@5/dist/echarts.min.js"></script>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { background: #0a0e27; color: #fff; font-family: Arial, sans-serif; padding: 20px; min-height: 100vh; }
        .container { max-width: 1400px; margin: 0 auto; }
        h1 { text-align: center; font-size: 36px; color: #00d4ff; margin-bottom: 30px; letter-spacing: 4px; }
        .row { display: grid; grid-template-columns: repeat(4, 1fr); gap: 20px; margin-bottom: 30px; }
        .card { background: rgba(255,255,255,0.06); border-radius: 16px; padding: 25px 20px; text-align: center; border: 1px solid rgba(0,212,255,0.15); }
        .card .number { font-size: 42px; font-weight: bold; color: #00d4ff; font-family: 'Courier New', monospace; text-shadow: 0 0 30px rgba(0,212,255,0.3); }
        .card .label { font-size: 14px; color: #8899aa; margin-top: 8px; letter-spacing: 1px; }
        .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; margin-bottom: 20px; }
        .chart-box { background: rgba(255,255,255,0.04); border-radius: 16px; padding: 20px; border: 1px solid rgba(255,255,255,0.06); }
        .chart-box h3 { color: #8899aa; font-size: 14px; margin-bottom: 10px; font-weight: normal; letter-spacing: 1px; }
        #chart1, #chart2 { height: 320px; width: 100%; }
        .update-time { text-align: center; color: #445566; font-size: 13px; margin-top: 20px; }
        .status-dot { display: inline-block; width: 10px; height: 10px; background: #00ff88; border-radius: 50%; margin-right: 8px; animation: pulse 1.5s infinite; }
        @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.3; } }
        .header-status { display: flex; justify-content: center; align-items: center; gap: 20px; margin-bottom: 20px; }
        .status-text { color: #667; font-size: 13px; }
        .order-flow-box { background: rgba(255,255,255,0.04); border-radius: 16px; padding: 20px; border: 1px solid rgba(255,255,255,0.06); margin-bottom: 20px; }
        .order-flow-box h3 { color: #8899aa; font-size: 14px; margin-bottom: 10px; font-weight: normal; letter-spacing: 1px; }
        #order-flow { height: 180px; overflow-y: auto; font-size: 13px; color: #8899aa; font-family: 'Courier New', monospace; padding-right: 10px; }
        #order-flow::-webkit-scrollbar { width: 4px; }
        #order-flow::-webkit-scrollbar-track { background: #1a1a3a; border-radius: 2px; }
        #order-flow::-webkit-scrollbar-thumb { background: #00d4ff; border-radius: 2px; }
        .flow-item { padding: 4px 0; border-bottom: 1px solid rgba(255,255,255,0.03); }
        .flow-time { color: #445566; }
        .flow-product { color: #00d4ff; }
        .flow-amount { color: #f5a623; }
    </style>
</head>
<body>
<div class="container">
    <h1>📊 电商实时交易监控大屏</h1>
    <div class="header-status">
        <span class="status-text"><span class="status-dot"></span>系统运行中</span>
        <span class="status-text" id="update_time">更新时间：--</span>
    </div>
    <div class="row">
        <div class="card"><div class="number" id="window_size">5s</div><div class="label">当前窗口</div></div>
        <div class="card"><div class="number" id="anomaly">🟢 正常</div><div class="label">异常状态</div></div>
        <div class="card"><div class="number" id="gmv">¥0.00</div><div class="label">最近5秒 GMV</div></div>
        <div class="card"><div class="number" id="orders">0</div><div class="label">最近5秒订单量</div></div>
        <div class="card"><div class="number" id="total_gmv">¥0.00</div><div class="label">累计 GMV</div></div>
        <div class="card"><div class="number" id="total_orders">0</div><div class="label">累计订单量</div></div>
    </div>
    <div class="order-flow-box">
        <h3>📋 实时订单流水</h3>
        <div id="order-flow"></div>
    </div>
    <div class="grid-2">
        <div class="chart-box"><h3>📈 GMV 实时趋势</h3><div id="chart1"></div></div>
        <div class="chart-box"><h3>🏆 热销商品 TOP 10</h3><div id="chart2"></div></div>
    </div>
    <div class="update-time">数据实时更新中</div>
</div>
<script>
    var chart1 = echarts.init(document.getElementById('chart1'));
    var chart2 = echarts.init(document.getElementById('chart2'));
    var gmvHistory = [];
    var flowDiv = document.getElementById('order-flow');

    function fetchData() {
        fetch('/api/data')
            .then(res => res.json())
            .then(d => {
                document.getElementById('gmv').textContent = '¥' + d.gmv.toFixed(2);
                document.getElementById('orders').textContent = d.orders;
                document.getElementById('total_gmv').textContent = '¥' + d.total_gmv.toFixed(2);
                document.getElementById('total_orders').textContent = d.total_orders;
                document.getElementById('update_time').textContent = '更新时间：' + d.update_time;

                // GMV 趋势图
                gmvHistory.push({time: d.update_time, value: d.gmv});
                if (gmvHistory.length > 30) gmvHistory.shift();
                chart1.setOption({
                    tooltip: { trigger: 'axis' },
                    grid: { left: '3%', right: '4%', bottom: '3%', containLabel: true },
                    xAxis: { type: 'category', data: gmvHistory.map(i => i.time.slice(11, 19)), axisLine: { lineStyle: { color: '#334' } }, axisLabel: { color: '#667' } },
                    yAxis: { type: 'value', splitLine: { lineStyle: { color: '#1a1a3a' } }, axisLabel: { color: '#667' } },
                    series: [{ type: 'line', data: gmvHistory.map(i => i.value), smooth: true, lineStyle: { color: '#00d4ff', width: 2 }, areaStyle: { color: 'rgba(0,212,255,0.1)' } }]
                });

                // 热销商品 TOP 10
                var sorted = Object.entries(d.products || {}).sort((a,b) => b[1] - a[1]).slice(0, 10);
                chart2.setOption({
                    tooltip: { trigger: 'axis' },
                    grid: { left: '10%', right: '4%', bottom: '3%', containLabel: true },
                    xAxis: { type: 'value', splitLine: { lineStyle: { color: '#1a1a3a' } }, axisLabel: { color: '#667' } },
                    yAxis: { type: 'category', data: sorted.map(i => i[0]).reverse(), axisLine: { lineStyle: { color: '#334' } }, axisLabel: { color: '#8899aa' } },
                    series: [{ type: 'bar', data: sorted.map(i => i[1]).reverse(), itemStyle: { color: '#f5a623', borderRadius: [0,4,4,0] } }]
                });

                // 实时订单流水
                if (d.last_order) {
                    var item = document.createElement('div');
                    item.className = 'flow-item';
                    item.innerHTML = '<span class="flow-time">' + d.last_order.timestamp + '</span>  ' +
                                     '<span class="flow-product">' + d.last_order.product + '</span>  ' +
                                     '¥<span class="flow-amount">' + d.last_order.amount.toFixed(2) + '</span>';
                    flowDiv.prepend(item);
                    if (flowDiv.children.length > 20) flowDiv.removeChild(flowDiv.lastChild);
                }
            });
    }

    fetchData();
    setInterval(fetchData, 3000);
</script>
</body>
</html>
'''

@app.route('/')
def index():
    return render_template_string(HTML)

@app.route('/api/data')
def api_data():
    gmv = float(r.get('gmv_last_5s') or 0)
    orders = int(r.get('order_count_last_5s') or 0)
    total_gmv = float(r.get('total_gmv') or 0)
    total_orders = int(r.get('total_orders') or 0)
    update_time = r.get('last_update') or '--'
    
    products_str = r.get('products')
    products = {}
    if products_str:
        try:
            products = json.loads(products_str)
        except:
            pass
    
    last_order_str = r.get('last_order')
    last_order = None
    if last_order_str:
        try:
            last_order = json.loads(last_order_str)
        except:
            pass
    
    return jsonify({
        'gmv': gmv,
        'orders': orders,
        'total_gmv': total_gmv,
        'total_orders': total_orders,
        'update_time': update_time,
        'products': products,
        'last_order': last_order
    })

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=7860, debug=False)
