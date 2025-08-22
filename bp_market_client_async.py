"""
异步WebSocket客户端模块
"""
import json
import time
import asyncio
import traceback
import aiohttp
import websockets
from typing import List, Optional, Dict, Callable, Any
from loguru import logger
import numpy as np
import base64
import nacl.signing
import sys
import os

# 添加路径处理，使文件能够直接运行
current_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, current_dir)

# 移除循环导入，改为直接使用 aiohttp 进行请求

WS_URL = 'wss://ws.backpack.exchange'
DEFAULT_WINDOW = 5000


def create_signature(secret_key: str, message: str) -> Optional[str]:
    """
    创建API签名

    Args:
        secret_key: API密钥
        message: 要签名的消息

    Returns:
        签名字符串或None（如果签名失败）
    """
    try:
        # 确保 base64 字符串有正确的填充
        padded_key = secret_key + '=' * (4 - len(secret_key) % 4) if len(secret_key) % 4 else secret_key
        decoded_key = base64.b64decode(padded_key)
        signing_key = nacl.signing.SigningKey(decoded_key)
        signature = signing_key.sign(message.encode('utf-8')).signature
        return base64.b64encode(signature).decode('utf-8')
    except Exception as e:
        logger.error(f"签名创建失败: {e}")
        logger.error("无法创建API签名，程序将终止")
        return None


def calculate_volatility(prices: List[float], window: int = 20) -> float:
    """
    计算波动率

    Args:
        prices: 价格列表
        window: 计算窗口大小

    Returns:
        波动率百分比
    """
    if len(prices) < window:
        return 0

    recent_prices = prices[-window:]
    if len(recent_prices) < 2:
        return 0
    
    returns = np.diff(recent_prices) / recent_prices[:-1]
    return np.std(returns) * 100


class ConnectionState:
    """连接状态管理"""
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RECONNECTING = "reconnecting"


class AsyncBackpackWebSocket:
    def __init__(self, api_key: str, secret_key: str, symbol: str, 
                 on_message_callback: Optional[Callable] = None, 
                 auto_reconnect: bool = True):
        """
        初始化异步WebSocket客户端

        Args:
            api_key: API密钥
            secret_key: API密钥
            symbol: 交易对符号
            on_message_callback: 消息回调函数
            auto_reconnect: 是否自动重连
        """
        self.api_key = api_key
        self.secret_key = secret_key
        self.symbol = symbol
        self.websocket = None
        self.on_message_callback = on_message_callback
        
        # 连接状态管理
        self.connection_state = ConnectionState.DISCONNECTED
        self._state_lock = asyncio.Lock()
        
        # 市场数据
        self.last_price = None
        self.bid_price = None
        self.ask_price = None
        self.orderbook = {"bids": [], "asks": []}
        self.order_updates = []
        self.historical_prices = []
        self.max_price_history = 100

        # 重连相关参数
        self.auto_reconnect = auto_reconnect
        self.reconnect_delay = 1
        self.max_reconnect_delay = 30
        self.reconnect_attempts = 0
        self.max_reconnect_attempts = 10
        self.running = False

        # 记录已订阅的频道
        self.subscriptions = set()

        # 添加心跳检测
        self.last_heartbeat = time.time()
        self.heartbeat_interval = 30
        self.heartbeat_task = None
        self.ping_task = None
        self.ping_interval = 20  # 每20秒主动发送一次ping
        
        # 添加消息监听任务引用
        self.listen_task = None
        
        # 精度参数 (与bp_client_async保持一致)
        self.quantity_precision = 3
        self.price_precision = 4

    async def _update_connection_state(self, new_state: str) -> None:
        """线程安全地更新连接状态"""
        async with self._state_lock:
            old_state = self.connection_state
            self.connection_state = new_state
            if old_state != new_state:
                logger.debug(f"连接状态变更: {old_state} -> {new_state}")

    async def _is_state(self, state: str) -> bool:
        """线程安全地检查连接状态"""
        async with self._state_lock:
            return self.connection_state == state

    async def initialize_orderbook(self) -> bool:
        """通过REST API获取订单簿初始快照"""
        try:
            # 直接使用 aiohttp 发送请求，避免循环导入
            base_url = 'https://api.backpack.exchange'
            url = f"{base_url}/api/v1/depth"
            params = {"symbol": self.symbol, "limit": 20}
            
            timeout = aiohttp.ClientTimeout(total=10)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(url, params=params) as response:
                    if response.status != 200:
                        logger.error(f"获取订单簿失败，状态码: {response.status}")
                        return False
                    
                    order_book = await response.json()
            
            if isinstance(order_book, dict) and "error" in order_book:
                logger.error(f"初始化订单簿失败: {order_book['error']}")
                return False

            # 重置并填充orderbook数据结构
            bids = [[float(price), float(quantity)] 
                   for price, quantity in order_book.get('bids', [])]
            asks = [[float(price), float(quantity)] 
                   for price, quantity in order_book.get('asks', [])]

            # 按价格排序
            bids.sort(key=lambda x: x[0], reverse=True)
            asks.sort(key=lambda x: x[0])

            self.orderbook = {"bids": bids, "asks": asks}

            logger.info(f"订单簿初始化成功: {len(bids)} 个买单, {len(asks)} 个卖单")

            # 初始化最高买价和最低卖价
            if bids:
                self.bid_price = bids[0][0]
            if asks:
                self.ask_price = asks[0][0]
            if self.bid_price and self.ask_price:
                self.last_price = (self.bid_price + self.ask_price) / 2
                self.add_price_to_history(self.last_price)

            return True
        except Exception as e:
            logger.error(f"初始化订单簿时出错: {e}")
            logger.debug(traceback.format_exc())
            return False

    def add_price_to_history(self, price: float) -> None:
        """添加价格到历史记录用于计算波动率"""
        if price and price > 0:
            self.historical_prices.append(price)
            if len(self.historical_prices) > self.max_price_history:
                self.historical_prices = self.historical_prices[-self.max_price_history:]

    def get_volatility(self, window: int = 20) -> float:
        """获取当前波动率"""
        return calculate_volatility(self.historical_prices, window)

    async def start_heartbeat(self) -> None:
        """开始心跳检测任务"""
        if self.heartbeat_task is None or self.heartbeat_task.done():
            self.heartbeat_task = asyncio.create_task(self._heartbeat_check())
        if self.ping_task is None or self.ping_task.done():
            self.ping_task = asyncio.create_task(self._ping_sender())

    async def _heartbeat_check(self) -> None:
        """定期检查WebSocket连接状态并在需要时重连"""
        while self.running:
            current_time = time.time()
            time_since_last_heartbeat = current_time - self.last_heartbeat

            # 更宽松的心跳检测，避免网络抖动导致不必要的重连
            heartbeat_timeout = self.heartbeat_interval * 4  # 从3倍改为4倍
            
            if (time_since_last_heartbeat > heartbeat_timeout and 
                await self._is_state(ConnectionState.CONNECTED)):
                
                # 先尝试检查实际连接状态，而不是立即重连
                if not await self.is_connected():
                    logger.warning(f"心跳检测超时 ({time_since_last_heartbeat:.1f}秒)，连接已断开，尝试重新连接")
                    await self._trigger_reconnect()
                else:
                    # 连接正常但心跳超时，更新心跳时间，可能是服务器忙碌
                    logger.debug(f"心跳超时但连接正常，重置心跳计时器")
                    self.last_heartbeat = current_time
                    
            await asyncio.sleep(15)  # 进一步增加检测间隔，减少CPU占用

    async def _ping_sender(self) -> None:
        """定期发送ping消息维持连接"""
        consecutive_failures = 0
        max_failures = 3  # 连续失败3次后退出
        
        while self.running:
            try:
                # 检查状态和websocket对象是否存在
                if (await self._is_state(ConnectionState.CONNECTED) and 
                    self.websocket):
                    try:
                        ping_message = {"ping": int(time.time() * 1000)}
                        await self.websocket.send(json.dumps(ping_message))
                        logger.debug("发送ping消息")
                        consecutive_failures = 0  # 重置失败计数
                    except websockets.exceptions.ConnectionClosed:
                        logger.debug("WebSocket连接已关闭，停止发送ping")
                        break
                    except Exception as send_error:
                        consecutive_failures += 1
                        logger.debug(f"发送ping失败 ({consecutive_failures}/{max_failures}): {send_error}")
                        if consecutive_failures >= max_failures:
                            logger.warning("连续发送ping失败次数过多，停止ping任务")
                            break
                    
                # 等待下一次ping
                await asyncio.sleep(self.ping_interval)
                
            except asyncio.CancelledError:
                logger.debug("ping任务被取消")
                break
            except Exception as e:
                logger.debug(f"ping循环异常: {e}")
                break
                
        logger.debug("ping发送任务已退出")

    async def _trigger_reconnect(self) -> None:
        """触发重连"""
        # 防止重连风暴，确保只有一个重连任务在运行
        if (not await self._is_state(ConnectionState.RECONNECTING) and 
            not await self._is_state(ConnectionState.CONNECTING)):
            asyncio.create_task(self.reconnect())

    async def connect(self) -> None:
        """建立WebSocket连接"""
        try:
            self.running = True
            self.reconnect_attempts = 0
            await self._update_connection_state(ConnectionState.CONNECTING)
            
            # 初始化订单簿
            if not await self.initialize_orderbook():
                logger.error("订单簿初始化失败")
                return
            
            # 建立WebSocket连接，添加超时控制
            self.websocket = await asyncio.wait_for(
                websockets.connect(WS_URL), 
                timeout=10.0
            )
            
            # 验证连接是否真正建立
            if not await self.is_connected():
                logger.error("WebSocket连接创建后状态检查失败")
                await self._update_connection_state(ConnectionState.DISCONNECTED)
                return
                
            await self._update_connection_state(ConnectionState.CONNECTED)

            # 添加调试信息，了解websocket对象类型
            logger.debug(f"WebSocket对象类型: {type(self.websocket)}")
            logger.debug(f"WebSocket对象属性: {[attr for attr in dir(self.websocket) if not attr.startswith('_')]}")
            
            logger.info("WebSocket连接已建立")
            self.last_heartbeat = time.time()
            
            # 启动心跳检测
            await self.start_heartbeat()
            
            # 订阅市场数据
            await self.subscribe_bookTicker()
            await self.subscribe_depth()
            
            # 取消旧的监听任务（如果存在）
            if self.listen_task and not self.listen_task.done():
                self.listen_task.cancel()
                try:
                    await self.listen_task
                except asyncio.CancelledError:
                    pass
            
            # 开始新的消息监听
            self.listen_task = asyncio.create_task(self._listen_messages())
            
        except Exception as e:
            logger.error(f"初始化WebSocket连接时出错: {e}")
            await self._update_connection_state(ConnectionState.DISCONNECTED)

    async def _listen_messages(self) -> None:
        """监听WebSocket消息"""
        try:
            async for message in self.websocket:
                await self._handle_message(message)
        except websockets.exceptions.ConnectionClosed:
            logger.warning("WebSocket连接已关闭")
            await self._update_connection_state(ConnectionState.DISCONNECTED)
            if self.auto_reconnect and self.running:
                await self._trigger_reconnect()
        except Exception as e:
            logger.error(f"监听消息时出错: {e}")
            await self._update_connection_state(ConnectionState.DISCONNECTED)

    async def _handle_message(self, message: str) -> None:
        """处理WebSocket消息"""
        try:
            data = json.loads(message)

            # 处理ping pong消息
            if isinstance(data, dict) and data.get("ping"):
                await self._handle_ping(data)
                return
            if isinstance(data, dict) and data.get("pong"):
                self.last_heartbeat = time.time()
                logger.debug("收到pong消息")
            if "stream" in data and "data" in data:
                await self._handle_stream_data(data["stream"], data["data"])

        except Exception as e:
            logger.error(f"处理WebSocket消息时出错: {e}")

    async def _handle_ping(self, data: Dict) -> None:
        """处理ping消息"""
        try:
            pong_message = {"pong": data.get("ping")}
            if self.websocket and await self._is_state(ConnectionState.CONNECTED):
                await self.websocket.send(json.dumps(pong_message))
                self.last_heartbeat = time.time()
                logger.debug("回复pong消息")
        except Exception as e:
            logger.debug(f"发送pong消息失败: {e}")

    async def _handle_stream_data(self, stream: str, event_data: Dict) -> None:
        """处理流数据"""
        # 处理bookTicker
        if stream.startswith("bookTicker."):
            self._handle_book_ticker(event_data)
        # 处理depth
        elif stream.startswith("depth."):
            self._handle_depth_update(event_data)
        # 订单更新数据流
        elif stream.startswith("account.orderUpdate."):
            self.order_updates.append(event_data)

        # 调用用户回调
        if self.on_message_callback:
            await self.on_message_callback(stream, event_data)

    def _handle_book_ticker(self, event_data: Dict) -> None:
        """处理bookTicker数据"""
        if 'b' in event_data and 'a' in event_data:
            self.bid_price = float(event_data['b'])
            self.ask_price = float(event_data['a'])
            self.last_price = (self.bid_price + self.ask_price) / 2
            self.add_price_to_history(self.last_price)

    def _handle_depth_update(self, event_data: Dict) -> None:
        """处理深度更新数据"""
        if 'b' in event_data and 'a' in event_data:
            self._update_orderbook(event_data)

    def _update_orderbook(self, data: Dict) -> None:
        """更新订单簿"""
        # 处理买单更新
        if 'b' in data:
            self._update_order_side(data['b'], self.orderbook["bids"], reverse=True)

        # 处理卖单更新
        if 'a' in data:
            self._update_order_side(data['a'], self.orderbook["asks"], reverse=False)

    def _update_order_side(self, updates: List, orders: List, reverse: bool) -> None:
        """更新订单簿的一边（买单或卖单）"""
        price_to_index = {order[0]: i for i, order in enumerate(orders)}
        
        for price_str, qty_str in updates:
            price = float(price_str)
            quantity = float(qty_str)
            
            if quantity == 0:
                # 移除价位
                if price in price_to_index:
                    index = price_to_index[price]
                    orders.pop(index)
                    price_to_index = {order[0]: i for i, order in enumerate(orders)}
            else:
                # 更新或插入价位
                if price in price_to_index:
                    index = price_to_index[price]
                    orders[index] = [price, quantity]
                else:
                    orders.append([price, quantity])
                    orders.sort(key=lambda x: x[0], reverse=reverse)

    async def subscribe_bookTicker(self) -> bool:
        """订阅最优价格"""
        return await self._subscribe_channel(f"bookTicker.{self.symbol}", "bookTicker")

    async def subscribe_depth(self) -> bool:
        """订阅深度信息"""
        return await self._subscribe_channel(f"depth.{self.symbol}", "depth")

    async def _subscribe_channel(self, channel: str, channel_type: str) -> bool:
        """统一的订阅方法"""
        if not await self._is_state(ConnectionState.CONNECTED) or not self.websocket:
            logger.warning(f"WebSocket未连接，无法订阅{channel_type}")
            return False

        try:
            message = {
                "method": "SUBSCRIBE",
                "params": [channel]
            }
            await self.websocket.send(json.dumps(message))
            self.subscriptions.add(channel_type)
            logger.info(f"订阅 {self.symbol} 的{channel_type}成功")
            return True
        except Exception as e:
            logger.error(f"订阅{channel_type}失败: {e}")
            return False

    async def private_subscribe(self, stream: str) -> bool:
        """订阅私有数据流"""
        if not await self._is_state(ConnectionState.CONNECTED) or not self.websocket:
            logger.warning("WebSocket未连接，无法订阅私有数据流")
            return False

        try:
            timestamp = str(int(time.time() * 1000))
            window = DEFAULT_WINDOW
            sign_message = f"instruction=subscribe&timestamp={timestamp}&window={window}"
            signature = create_signature(self.secret_key, sign_message)

            if not signature:
                logger.error("签名创建失败，无法订阅私有数据流")
                return False

            message = {
                "method": "SUBSCRIBE",
                "params": [stream],
                "signature": [self.api_key, signature, timestamp, window]
            }

            await self.websocket.send(json.dumps(message))
            logger.info(f"已订阅私有数据流: {stream}")
            self.subscriptions.add(stream)
            return True
        except Exception as e:
            logger.error(f"订阅私有数据流失败: {e}")
            return False

    async def reconnect(self) -> bool:
        """重新连接WebSocket"""
        if not self.running or self.reconnect_attempts >= self.max_reconnect_attempts:
            logger.warning(f"重连次数超过上限 ({self.max_reconnect_attempts})，停止重连")
            return False

        if await self._is_state(ConnectionState.RECONNECTING):
            logger.debug("重连已在进行中，跳过此次重连请求")
            return False

        await self._update_connection_state(ConnectionState.RECONNECTING)
        self.reconnect_attempts += 1
        
        delay = min(self.reconnect_delay * (2 ** (self.reconnect_attempts - 1)), 
                   self.max_reconnect_delay)

        logger.info(f"尝试第 {self.reconnect_attempts} 次重连，等待 {delay} 秒...")
        await asyncio.sleep(delay)

        # 先停止所有运行中的任务，避免干扰重连
        await self._cancel_tasks([
            ("旧的消息监听任务", self.listen_task),
            ("旧的心跳检测任务", self.heartbeat_task),
            ("旧的ping任务", self.ping_task)
        ])
        
        # 清理现有连接
        await self._cleanup_connection()

        try:
            # 创建新的WebSocket连接，添加超时控制
            self.websocket = await asyncio.wait_for(
                websockets.connect(WS_URL), 
                timeout=10.0
            )
            
            # 验证连接是否真正建立
            if not await self.is_connected():
                logger.error("WebSocket连接创建后状态检查失败")
                return False
                
            await self._update_connection_state(ConnectionState.CONNECTED)
            logger.debug(f"重连WebSocket对象类型: {type(self.websocket)}")
            
            self.last_heartbeat = time.time()
            
            # 重新启动心跳和ping任务
            await self.start_heartbeat()
            
            # 保存之前的订阅状态并重新订阅
            previous_subscriptions = self.subscriptions.copy()
            self.subscriptions.clear()
            
            for sub in previous_subscriptions:
                if sub == "bookTicker":
                    await self.subscribe_bookTicker()
                elif sub == "depth":
                    await self.subscribe_depth()
            
            # 开始新的消息监听（旧任务已在前面被取消）
            self.listen_task = asyncio.create_task(self._listen_messages())
            
            logger.info(f"第 {self.reconnect_attempts} 次重连成功")
            self.reconnect_attempts = 0  # 重连成功后重置计数器
            return True

        except asyncio.TimeoutError:
            logger.error("重连超时")
            await self._update_connection_state(ConnectionState.DISCONNECTED)
            return False
        except Exception as e:
            logger.error(f"重连过程中发生错误: {e}")
            await self._update_connection_state(ConnectionState.DISCONNECTED)
            return False

    async def _cancel_tasks(self, tasks: list) -> None:
        """安全地取消多个异步任务"""
        for task_name, task in tasks:
            if task and not task.done():
                logger.debug(f"正在停止{task_name}...")
                task.cancel()
                try:
                    await asyncio.wait_for(task, timeout=5.0)
                except asyncio.CancelledError:
                    logger.debug(f"{task_name}已停止")
                except asyncio.TimeoutError:
                    logger.warning(f"{task_name}停止超时")
                except Exception as e:
                    logger.warning(f"停止{task_name}时出错: {e}")

    async def _cleanup_connection(self) -> None:
        """清理现有连接"""
        try:
            self.subscriptions.clear()

            if self.websocket:
                try:
                    # 给WebSocket一些时间优雅关闭
                    if not self.websocket.closed:
                        await asyncio.wait_for(self.websocket.close(), timeout=3.0)
                except asyncio.TimeoutError:
                    logger.warning("WebSocket关闭超时")
                except Exception as e:
                    logger.debug(f"关闭WebSocket时的预期错误: {e}")
                finally:
                    self.websocket = None

            await asyncio.sleep(0.1)  # 给系统一些时间清理资源

        except Exception as e:
            logger.error(f"清理连接时出错: {e}")

    async def close(self) -> None:
        """完全关闭WebSocket连接"""
        try:
            logger.info("主动关闭WebSocket连接...")
            self.running = False
            await self._update_connection_state(ConnectionState.DISCONNECTED)

            # 安全取消所有异步任务
            await self._cancel_tasks([
                ("消息监听任务", self.listen_task),
                ("心跳检测任务", self.heartbeat_task),
                ("ping任务", self.ping_task)
            ])

            # 清理连接
            await self._cleanup_connection()

            # 重置订阅状态
            self.subscriptions.clear()
            
            # 清理任务引用
            self.listen_task = None
            self.heartbeat_task = None
            self.ping_task = None
            
            logger.info("WebSocket连接已完全关闭")
        except Exception as e:
            logger.error(f"关闭WebSocket连接时发生错误: {e}")
            traceback.print_exc()

    def get_current_price(self) -> Optional[float]:
        """获取当前价格"""
        return self.last_price

    def get_bid_ask(self) -> tuple[Optional[float], Optional[float]]:
        """获取买卖价"""
        return self.bid_price, self.ask_price

    async def get_orderbook(self) -> Dict[str, List]:
        """获取当前订单簿快照"""
        if not self.orderbook["bids"] and not self.orderbook["asks"]:
            # 如果订单簿为空，尝试重新初始化
            if not await self.initialize_orderbook():
                logger.warning("订单簿初始化失败，返回空数据")
                return {"bids": [], "asks": []}
        
        return {
            "bids": self.orderbook["bids"].copy(),
            "asks": self.orderbook["asks"].copy(),
            "timestamp": int(time.time() * 1000)
        }

    async def get_current_prices(self) -> Dict[str, Optional[float]]:
        """获取当前价格信息"""
        return {
            "last_price": self.last_price,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "mid_price": (self.bid_price + self.ask_price) / 2 if self.bid_price and self.ask_price else None,
            "spread": self.ask_price - self.bid_price if self.bid_price and self.ask_price else None,
            "spread_percentage": ((self.ask_price - self.bid_price) / self.bid_price * 100) if self.bid_price and self.ask_price else None
        }

    async def get_market_depth_analysis(self, depth_levels: int = 5) -> Dict[str, Any]:
        """获取市场深度分析"""
        orderbook = await self.get_orderbook()
        if not orderbook["bids"] or not orderbook["asks"]:
            return {}
        
        try:
            # 分析指定深度的买卖单
            bid_analysis = self._analyze_depth_side(orderbook["bids"][:depth_levels], "bid")
            ask_analysis = self._analyze_depth_side(orderbook["asks"][:depth_levels], "ask")
            
            # 计算买卖压力
            total_bid_volume = bid_analysis["total_volume"]
            total_ask_volume = ask_analysis["total_volume"]
            total_volume = total_bid_volume + total_ask_volume
            
            buy_pressure = total_bid_volume / total_volume if total_volume > 0 else 0
            sell_pressure = total_ask_volume / total_volume if total_volume > 0 else 0
            
            return {
                "bid_analysis": bid_analysis,
                "ask_analysis": ask_analysis,
                "buy_pressure": buy_pressure,
                "sell_pressure": sell_pressure,
                "volume_imbalance": (total_bid_volume - total_ask_volume) / total_volume if total_volume > 0 else 0,
                "depth_levels": depth_levels,
                "timestamp": int(time.time() * 1000)
            }
        except Exception as e:
            logger.error(f"分析市场深度失败: {e}")
            return {}

    def _analyze_depth_side(self, orders: List[List[float]], side: str) -> Dict[str, Any]:
        """分析单边深度数据"""
        if not orders:
            return {"total_volume": 0, "avg_price": 0, "price_levels": 0, "orders": []}
        
        total_volume = sum(qty for price, qty in orders)
        weighted_price_sum = sum(price * qty for price, qty in orders)
        avg_price = weighted_price_sum / total_volume if total_volume > 0 else 0
        
        return {
            "total_volume": total_volume,
            "avg_price": avg_price,
            "price_levels": len(orders),
            "best_price": orders[0][0] if orders else 0,
            "worst_price": orders[-1][0] if orders else 0,
            "orders": orders
        }

    async def is_connected(self) -> bool:
        """检查连接状态"""
        if not await self._is_state(ConnectionState.CONNECTED):
            return False
        if not self.websocket:
            return False
        try:
            # 优先使用非阻塞的状态检查
            if hasattr(self.websocket, 'closed'):
                return not self.websocket.closed
            elif hasattr(self.websocket, 'state'):
                # 检查websocket的state属性 - 更准确的状态检查
                state_str = str(self.websocket.state)
                return 'OPEN' in state_str.upper()
            elif hasattr(self.websocket, 'open'):
                return self.websocket.open
            else:
                # 最后才使用可能阻塞的ping检测，并设置超时
                try:
                    await asyncio.wait_for(self.websocket.ping(), timeout=1.0)
                    return True
                except (asyncio.TimeoutError, Exception):
                    return False
        except Exception as e:
            logger.debug(f"检查连接状态时出错: {e}")
            return False

    async def get_connection_state(self) -> str:
        """获取当前连接状态"""
        return self.connection_state
    
    async def get_connection_stats(self) -> dict:
        """获取连接统计信息"""
        return {
            "state": self.connection_state,
            "running": self.running,
            "reconnect_attempts": self.reconnect_attempts,
            "max_reconnects": self.max_reconnect_attempts,
            "last_heartbeat": self.last_heartbeat,
            "time_since_heartbeat": time.time() - self.last_heartbeat,
            "websocket_connected": await self.is_connected(),
            "subscriptions": list(self.subscriptions),
            "tasks_status": {
                "listen_task": self.listen_task and not self.listen_task.done(),
                "heartbeat_task": self.heartbeat_task and not self.heartbeat_task.done(),
                "ping_task": self.ping_task and not self.ping_task.done()
            }
        }

    def get_liquidity_profile(self, depth_percentage: float = 0.01) -> Optional[Dict[str, float]]:
        """分析市场流动性特征"""
        if not self.orderbook["bids"] or not self.orderbook["asks"]:
            return None

        mid_price = (self.bid_price + self.ask_price) / 2 if self.bid_price and self.ask_price else None
        if not mid_price:
            return None

        # 计算价格范围
        min_price = mid_price * (1 - depth_percentage)
        max_price = mid_price * (1 + depth_percentage)

        # 分析买卖单流动性
        bid_volume = sum(qty for price, qty in self.orderbook["bids"] if price >= min_price)
        ask_volume = sum(qty for price, qty in self.orderbook["asks"] if price <= max_price)

        # 计算买卖比例
        ratio = bid_volume / ask_volume if ask_volume > 0 else float('inf')

        # 买卖压力差异
        total_volume = bid_volume + ask_volume
        imbalance = (bid_volume - ask_volume) / total_volume if total_volume > 0 else 0

        return {
            'bid_volume': bid_volume,
            'ask_volume': ask_volume,
            'volume_ratio': ratio,
            'imbalance': imbalance,
            'mid_price': mid_price
        }

    async def check_and_reconnect_if_needed(self) -> bool:
        """检查连接状态并在需要时重连"""
        if not await self.is_connected() and not await self._is_state(ConnectionState.RECONNECTING):
            logger.info("外部检查发现连接断开，触发重连...")
            await self._trigger_reconnect()
        return await self.is_connected()


    def get_subscription_status(self) -> Dict[str, bool]:
        """获取订阅状态"""
        return {
            'bookTicker': 'bookTicker' in self.subscriptions,
            'depth': 'depth' in self.subscriptions,
            'total_subscriptions': len(self.subscriptions)
        }


    def get_raw_orderbook_data(self) -> Dict[str, List]:
        """
        获取原始订单簿数据，供外部进行价格分析
        
        Returns:
            Dict: 原始订单簿数据
                {
                    'bids': [[price, quantity], ...],  # 买单列表，按价格从高到低
                    'asks': [[price, quantity], ...],  # 卖单列表，按价格从低到高
                    'timestamp': int                    # 时间戳
                }
        """
        return {
            'bids': self.orderbook['bids'].copy() if self.orderbook['bids'] else [],
            'asks': self.orderbook['asks'].copy() if self.orderbook['asks'] else [],
            'timestamp': int(time.time() * 1000)
        }

    async def get_market_statistics(self, window_minutes: int = 60) -> Dict[str, Any]:
        """获取市场统计信息"""
        try:
            current_time = time.time()
            cutoff_time = current_time - (window_minutes * 60)
            
            # 过滤时间窗口内的价格
            recent_prices = []
            for i, price in enumerate(self.historical_prices):
                # 假设价格是按时间顺序添加的
                price_time = current_time - (len(self.historical_prices) - i) * 30  # 假设每30秒一个价格点
                if price_time >= cutoff_time:
                    recent_prices.append(price)
            
            if len(recent_prices) < 2:
                return {"error": "数据不足"}
            
            # 计算统计数据
            current_price = recent_prices[-1]
            first_price = recent_prices[0]
            high_price = max(recent_prices)
            low_price = min(recent_prices)
            
            price_change = current_price - first_price
            price_change_percent = (price_change / first_price * 100) if first_price != 0 else 0
            
            volatility = self.get_volatility(min(20, len(recent_prices)))
            
            return {
                "symbol": self.symbol,
                "current_price": current_price,
                "price_change": price_change,
                "price_change_percent": price_change_percent,
                "high": high_price,
                "low": low_price,
                "volatility": volatility,
                "data_points": len(recent_prices),
                "window_minutes": window_minutes,
                "timestamp": int(current_time * 1000)
            }
        except Exception as e:
            logger.error(f"获取市场统计失败: {e}")
            return {"error": str(e)}

