import time
import base64
import traceback
from decimal import Decimal
from typing import Optional, Dict, Union, List
import aiohttp
import asyncio
import json
import urllib.parse
from loguru import logger
import numpy as np
from cryptography.hazmat.primitives.asymmetric import ed25519
from 开单.bp_sdk.bp_market_client_async import AsyncBackpackWebSocket

class AsyncBackpackClient:
    def __init__(self, api_key, api_secret, symbol=None):
        self.base_url = 'https://api.backpack.exchange'
        self.api_key = api_key
        self.api_secret = api_secret
        try:
            # 确保 base64 字符串有正确的填充
            padded_secret = api_secret + '=' * (4 - len(api_secret) % 4) if len(api_secret) % 4 else api_secret
            decoded_secret = base64.b64decode(padded_secret)
            self.verifying_key = ed25519.Ed25519PrivateKey.from_private_bytes(decoded_secret)
        except Exception as e:
            logger.error(f"API密钥解码失败: {e}")
            logger.error("请检查API密钥格式是否正确")
            raise ValueError(f"无效的API密钥格式: {e}")
        self.symbol = symbol  # 添加symbol属性
        # 初始化精度参数
        self.quantity_precision = 3
        self.price_precision = 4
        self.min_notional = 5.0
        self.min_quantity = 0.01
        self.base_asset = None
        self.quote_asset = None

        self.active_buy_orders = []
        self.active_sell_orders = []

        # 状态跟踪
        self.active_orders = {}  # 订单ID -> 订单信息
        
        # 请求配置
        self.request_timeout = 10
        self.max_retries = 3
        self.retry_delay = 1  # 秒
        # 如果提供了symbol，自动加载市场信息 (需要异步调用)
        self._symbol_to_load = symbol
        
        # 市场数据客户端（延迟初始化）
        self.market_client = None
    
    async def __aenter__(self):
        """异步上下文管理器入口"""
        if hasattr(self, '_symbol_to_load') and self._symbol_to_load:
            await self.load_symbol_info(self._symbol_to_load)
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """异步上下文管理器出口"""
        if self.market_client:
            await self.market_client.close()

    def _get_timestamp(self):
        """获取当前时间戳（毫秒）"""
        return int(time.time() * 1000)

    async def init_market_client(self):
        """初始化市场数据客户端"""
        if not self.market_client and self.symbol:
            try:
                self.market_client = AsyncBackpackWebSocket(
                    api_key=self.api_key,
                    secret_key=self.api_secret,
                    symbol=self.symbol,
                    auto_reconnect=True
                )
                await self.market_client.connect()
                logger.info(f"已初始化{self.symbol}的实时市场数据客户端")
                return True
            except Exception as e:
                traceback.print_exc()
                logger.error(f"初始化市场数据客户端失败: {e}")
                self.market_client = None
                return False
        return self.market_client is not None

    async def get_realtime_orderbook(self) -> Optional[Dict]:
        """获取实时订单簿数据"""
        if not self.market_client:
            if not await self.init_market_client():
                logger.warning("使用REST API获取订单簿数据")
                return await self.get_depth_fallback(self.symbol)
        
        try:
            # 检查连接状态
            if not await self.market_client.is_connected():
                await self.market_client.check_and_reconnect_if_needed()
            
            return await self.market_client.get_orderbook()
        except Exception as e:
            logger.error(f"获取实时订单簿失败: {e}")
            return await self.get_depth_fallback(self.symbol)

    async def get_depth_fallback(self, symbol, limit=10):
        """备用的深度数据获取方法（REST API）"""
        try:
            symbol_book_list = await self.public_request("GET", "/api/v1/depth", {"symbol": symbol, "limit": limit})
            if not symbol_book_list or not isinstance(symbol_book_list, dict) or not symbol_book_list.get('asks') or not symbol_book_list.get('bids'):
                logger.warning(f"无法获取{symbol}市场深度数据")
                return None
                
            # 解析订单簿 - 买单从高到低，卖单从低到高
            bids = [[float(price), float(qty)] for price, qty in symbol_book_list.get('bids', [])]
            asks = [[float(price), float(qty)] for price, qty in symbol_book_list.get('asks', [])]

            # 按价格排序 - 确保买单从高到低，卖单从低到高
            bids = sorted(bids, key=lambda x: x[0], reverse=True)  # 买单从高到低
            asks = sorted(asks, key=lambda x: x[0])  # 卖单从低到高

            return {
                'bids': bids,
                'asks': asks,
                'timestamp': int(time.time() * 1000)
            }
        except Exception as e:
            logger.error(f"获取备用深度数据出错: {str(e)}")
            return None

    async def get_market_price_info(self, size: float) -> Optional[Dict]:
        """
        获取市场价格信息（包含滑点分析）
        
        Args:
            size: 交易数量
            
        Returns:
            Dict: 包含买入和卖出的平均价格和总金额
                {
                    'asks': {
                        'asks_avg_price': float,  # 买入平均价格
                        'asks_total_cost': float,  # 买入总成本
                        'actual_amount': float,   # 实际可交易数量
                        'slippage': float        # 滑点百分比
                    },
                    'bids': {
                        'bids_avg_price': float,  # 卖出平均价格
                        'bids_total_cost': float,  # 卖出总收入
                        'actual_amount': float,   # 实际可交易数量
                        'slippage': float        # 滑点百分比
                    },
                    'symbol': str,  # 交易对
                    'size': float,  # 交易数量
                    'timestamp': int  # 时间戳
                }
                如果发生错误则返回None
        """
        try:
            # 优先使用WebSocket实时数据
            if not self.market_client:
                await self.init_market_client()
            
            if self.market_client:
                try:
                    # 获取原始订单簿数据
                    orderbook_data = self.market_client.get_raw_orderbook_data()
                    if orderbook_data and orderbook_data['bids'] and orderbook_data['asks']:
                        return self._analyze_price_info(orderbook_data, size)
                except Exception as e:
                    logger.error(f"获取实时价格信息失败: {e}")
            
            # 备用方案：使用REST API
            logger.warning("使用REST API备用方案获取价格信息")
            return await self._get_price_info_fallback(size)
            
        except Exception as e:
            logger.error(f"获取市场价格信息失败: {e}")
            return None

    def _analyze_price_info(self, orderbook_data: Dict, size: float) -> Dict:
        """
        分析订单簿数据并计算价格信息
        
        Args:
            orderbook_data: 原始订单簿数据
            size: 交易数量
            
        Returns:
            Dict: 价格分析结果
        """
        try:
            size_decimal = Decimal(str(size))
            
            result = {
                'symbol': self.symbol,
                'size': size,
                'timestamp': orderbook_data.get('timestamp', int(time.time() * 1000))
            }

            # 处理买入订单(asks) - 用户买入时消耗卖单
            total_cost_buy, total_amount_buy, avg_price_buy = self._process_orders(orderbook_data['asks'], size_decimal)
            if total_amount_buy > Decimal('0'):
                result['asks'] = {
                    'asks_avg_price': float(self.format_price(float(avg_price_buy), self.price_precision)),
                    'asks_total_cost': float(self.format_quantity(float(total_cost_buy), self.price_precision)),
                    'actual_amount': float(self.format_quantity(float(total_amount_buy), self.quantity_precision)),
                    'slippage': float((avg_price_buy - Decimal(str(orderbook_data['asks'][0][0]))) / Decimal(str(orderbook_data['asks'][0][0])) * 100) if orderbook_data['asks'] else 0
                }
                logger.debug(
                    f"{self.symbol} 买入分析 - 平均价格: {result['asks']['asks_avg_price']}, "
                    f"总成本: {result['asks']['asks_total_cost']}, "
                    f"实际数量: {result['asks']['actual_amount']}, "
                    f"滑点: {result['asks']['slippage']:.4f}%"
                )
            else:
                logger.warning(f"无法计算{self.symbol}买入价格，订单簿深度不足")

            # 处理卖出订单(bids) - 用户卖出时消耗买单
            total_cost_sell, total_amount_sell, avg_price_sell = self._process_orders(orderbook_data['bids'], size_decimal)
            if total_amount_sell > Decimal('0'):
                result['bids'] = {
                    'bids_avg_price': float(self.format_price(float(avg_price_sell), self.price_precision)),
                    'bids_total_cost': float(self.format_quantity(float(total_cost_sell), self.price_precision)),
                    'actual_amount': float(self.format_quantity(float(total_amount_sell), self.quantity_precision)),
                    'slippage': float((Decimal(str(orderbook_data['bids'][0][0])) - avg_price_sell) / Decimal(str(orderbook_data['bids'][0][0])) * 100) if orderbook_data['bids'] else 0
                }
                logger.debug(
                    f"{self.symbol} 卖出分析 - 平均价格: {result['bids']['bids_avg_price']}, "
                    f"总收入: {result['bids']['bids_total_cost']}, "
                    f"实际数量: {result['bids']['actual_amount']}, "
                    f"滑点: {result['bids']['slippage']:.4f}%"
                )
            else:
                logger.warning(f"无法计算{self.symbol}卖出价格，订单簿深度不足")

            return result

        except Exception as e:
            logger.error(f"分析价格信息失败: {str(e)}")
            return {}

    def format_quantity(self, quantity, precision):
        """
        格式化数量为正确的精度

        Args:
            quantity: 数量值（字符串、Decimal或数字）
            precision: 小数精度

        Returns:
            格式化后的数量字符串
        """
        # 转换quantity为Decimal以保证精度
        if isinstance(quantity, str):
            quantity = Decimal(quantity)
        elif isinstance(quantity, (int, float)):
            quantity = Decimal(str(quantity))

        # 使用quantize方法确保精确的数值舍入
        if precision > 0:
            precision_format = Decimal('0.' + '0' * (precision - 1) + '1')
            formatted_decimal = quantity.quantize(precision_format, rounding='ROUND_DOWN')
            formatted = f"{formatted_decimal:.{precision}f}"
        else:
            formatted = f"{int(quantity)}"

        # 移除尾随零和小数点
        return float(formatted.rstrip('0').rstrip('.') if '.' in formatted else formatted)

    def format_price(self, price, precision):
        """
        格式化价格为正确的精度

        Args:
            price: 价格值（字符串、Decimal或数字）
            precision: 小数精度

        Returns:
            格式化后的价格字符串
        """
        # 转换price为Decimal以保证精度
        if isinstance(price, str):
            price = Decimal(price)
        elif isinstance(price, (int, float)):
            price = Decimal(str(price))

        # 使用quantize方法确保精确的数值舍入
        if precision > 0:
            precision_format = Decimal('0.' + '0' * (precision - 1) + '1')
            formatted_decimal = price.quantize(precision_format, rounding='ROUND_DOWN')
            formatted = f"{formatted_decimal:.{precision}f}"
        else:
            formatted = f"{int(price)}"

        # 移除尾随零和小数点
        return float(formatted.rstrip('0').rstrip('.') if '.' in formatted else formatted)

    async def _get_price_info_fallback(self, size: float) -> Optional[Dict]:
        """备用价格信息获取方法"""
        try:
            orderbook = await self.get_depth_fallback(self.symbol)
            if not orderbook:
                return None
                
            size_decimal = Decimal(str(size))
            result = {}
            
            # 处理买入订单(asks)
            total_cost_buy, total_amount_buy, avg_price_buy = self._process_orders(orderbook['asks'], size_decimal)
            if total_amount_buy > Decimal('0'):
                result['asks'] = {
                    'asks_avg_price': float(avg_price_buy),
                    'asks_total_cost': float(total_cost_buy),
                }
            
            # 处理卖出订单(bids)
            total_cost_sell, total_amount_sell, avg_price_sell = self._process_orders(orderbook['bids'], size_decimal)
            if total_amount_sell > Decimal('0'):
                result['bids'] = {
                    'bids_avg_price': float(avg_price_sell),
                    'bids_total_cost': float(total_cost_sell),
                }
            
            return result
        except Exception as e:
            logger.error(f"备用价格信息获取失败: {e}")
            return None

    def _process_orders(self, orders: list, size_decimal: Decimal) -> tuple[Decimal, Decimal, Decimal]:
        """处理订单列表并返回总金额、总数量和平均价格"""
        total_money = Decimal('0')
        total_amount = Decimal('0')

        for price, qty in orders:
            price_decimal = Decimal(str(price))
            available_amount = Decimal(str(qty))

            if available_amount <= Decimal('0'):
                continue

            remaining_size = size_decimal - total_amount
            if remaining_size <= Decimal('0'):
                break

            needed_amount = min(remaining_size, available_amount)
            money = needed_amount * price_decimal

            total_money += money
            total_amount += needed_amount

            if total_amount >= size_decimal:
                break

        avg_price = total_money / total_amount if total_amount > Decimal('0') else Decimal('0')
        return total_money, total_amount, avg_price

    async def execute_order(
        self,
        symbol: str,
        side: str,
        order_type: str,
        time_in_force: Optional[str] = None,
        quantity: Optional[str] = None,
        price: Optional[str] = None,
        quote_quantity: Optional[str] = None,
        reduce_only: Optional[bool] = False,
    ):
        """
        下单接口
        
        Args:
            symbol: 交易对符号
            side: 订单方向 (Bid 买入, Ask 卖出)
            order_type: 订单类型 (Market 市价, Limit 限价等)
            time_in_force: 订单有效期 (GTC, IOC, FOK)
            quantity: 交易数量
            price: 订单价格 (限价单必填)
            quote_quantity: 交易金额 (市价单可用)
            reduce_only: 是否只减仓
            
        Returns:
            API下单响应，失败则返回None
        """
        # 验证必填参数
        if not symbol:
            logger.error("交易对不能为空")
            return None
            
        if side not in ["Bid", "Ask"]:
            logger.error("订单方向必须是 Bid 或 Ask")
            return None
            
        if order_type not in ["Market", "Limit"]:
            logger.error("无效的订单类型")
            return None
            
        # 验证限价单必须有价格
        if order_type == "Limit" and price is None:
            logger.error("限价单必须指定价格")
            return None
            
        # 验证数量
        if quantity is None and quote_quantity is None:
            logger.error("必须指定交易数量或交易金额")
            return None
        
        # 构建订单参数
        params = {
            "symbol": symbol,
            "side": side,
            "orderType": order_type,
            'reduceOnly': reduce_only,
        }
        
        # 添加条件参数
        if quantity is not None:
            params["quantity"] = quantity
        if price is not None:
            params["price"] = price
        if quote_quantity is not None:
            params["quoteQuantity"] = quote_quantity
        if time_in_force is not None:
            params["timeInForce"] = time_in_force
        elif order_type == "Limit":
            # 默认限价单使用GTC
            params["timeInForce"] = "GTC"
        
        logger.info(f"下单: {symbol} {side} {order_type} {'数量' if quantity else '金额'}={quantity or quote_quantity}")
        response = await self.authenticated_request("POST", "/api/v1/order", "orderExecute", params=params)
        
        if response and 'id' in response:
            logger.info(f"下单成功，订单ID: {response['id']}")
            # 更新活跃订单
            self.active_orders[response['id']] = response
        else:
            logger.error("下单失败")
            
        return response

    async def public_request(self, method, endpoint, params=None):
        """
        执行公共API请求
        
        Args:
            method: 请求方法 (GET, POST, DELETE)
            endpoint: API端点
            params: 请求参数
            
        Returns:
            API响应的JSON数据，失败则返回None
        """
        url = f"{self.base_url}{endpoint}"
        if params:
            query_string = urllib.parse.urlencode(params)
            url = f"{url}?{query_string}"

        logger.debug(f"公共API请求: {method} {url}")
        
        timeout = aiohttp.ClientTimeout(total=self.request_timeout)
        for retry in range(self.max_retries):
            try:
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.request(method, url) as response:
                        if response.status == 200:
                            return await response.json()
                        elif response.status == 429:  # 速率限制
                            retry_after = int(response.headers.get('Retry-After', self.retry_delay * (retry + 1)))
                            logger.warning(f"速率限制，等待 {retry_after} 秒后重试...")
                            await asyncio.sleep(retry_after)
                            continue
                        else:
                            text = await response.text()
                            logger.error(f"API请求失败: {response.status} - {text}")
                            if retry < self.max_retries - 1:
                                await asyncio.sleep(self.retry_delay * (retry + 1))
                                continue
                            return None
            except aiohttp.ClientError as e:
                logger.error(f"请求异常: {str(e)}")
                if retry < self.max_retries - 1:
                    await asyncio.sleep(self.retry_delay * (retry + 1))
                    continue
                return None
                
        return None

    def generate_sign(self, params: dict, instruction: str, timestamp: int, window: int):
        """
        生成API请求签名
        
        Args:
            params: 请求参数
            instruction: API指令类型
            timestamp: 请求时间戳（毫秒）
            window: 请求时间窗口（毫秒）
            
        Returns:
            Base64编码的请求签名
        """
        sign_str = f"instruction={instruction}"
        sorted_params_list = []
        
        for key, value in sorted(params.items()):
            # 处理不同类型的值
            if isinstance(value, bool):
                value = str(value).lower()
            elif value is None:
                continue  # 跳过None值
            elif isinstance(value, (int, float)):
                value = str(value)
            elif not isinstance(value, str):
                value = str(value)
                
            sorted_params_list.append(f"{key}={value}")
            
        sorted_params = "&".join(sorted_params_list)
        if sorted_params:
            sign_str += "&" + sorted_params
            
        sign_str += f"&timestamp={timestamp}&window={window}"
        
        try:
            signature_bytes = self.verifying_key.sign(sign_str.encode())
            encoded_signature = base64.b64encode(signature_bytes).decode()
            return encoded_signature
        except Exception as e:
            logger.error(f"生成签名出错: {str(e)}")
            raise

    def _generate_headers(self, params: dict, instruction: str, window: Optional[int] = None) -> dict:
        """
        生成认证请求头
        
        Args:
            params: 请求参数
            instruction: API指令类型
            window: 请求时间窗口（毫秒），默认5000
            
        Returns:
            包含认证信息的请求头字典
        """
        if window is None:
            window = 5000
        timestamp = self._get_timestamp()
        encoded_signature = self.generate_sign(params, instruction, timestamp, window)
        headers = {
            "X-API-Key": self.api_key,
            "X-Signature": encoded_signature,
            "X-Timestamp": str(timestamp),
            "X-Window": str(window),
            "Content-Type": "application/json; charset=utf-8",
        }

        return headers

    async def authenticated_request(self, method, endpoint, instruction, params=None):
        """
        执行需要认证的API请求
        
        Args:
            method: 请求方法 (GET, POST, DELETE)
            endpoint: API端点
            instruction: API指令类型
            params: 请求参数
            
        Returns:
            API响应的JSON数据，失败则返回None
        """
        url = f"{self.base_url}{endpoint}"
        window = 5000
        
        # 确保params不是None
        if params is None:
            params = {}
            
        # 移除日志中的敏感信息
        log_params = params.copy() if params else {}
        if "quantity" in log_params:
            log_params["quantity"] = "***"
        if "price" in log_params:
            log_params["price"] = "***"
        logger.debug(f"API请求: {method} {endpoint} {instruction} {log_params}")
        
        signature_headers = self._generate_headers(params=params, instruction=instruction, window=window)

        timeout = aiohttp.ClientTimeout(total=self.request_timeout)
        for retry in range(self.max_retries):
            try:
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    if method == "GET":
                        if params:
                            query_string = urllib.parse.urlencode(params)
                            url = f"{url}?{query_string}"
                        async with session.get(url, headers=signature_headers) as response:
                            if response.status in [200, 201, 202]:
                                return await response.json()
                            elif response.status == 429:  # 速率限制
                                retry_after = int(response.headers.get('Retry-After', self.retry_delay * (retry + 1)))
                                logger.warning(f"速率限制，等待 {retry_after} 秒后重试...")
                                await asyncio.sleep(retry_after)
                                continue
                            else:
                                text = await response.text()
                                logger.error(f"认证API请求失败: {response.status} - {text}")
                                if retry < self.max_retries - 1:
                                    await asyncio.sleep(self.retry_delay * (retry + 1))
                                    continue
                                return None
                    elif method in ["POST", "DELETE"]:
                        data = json.dumps(params) if params else None
                        method_func = session.post if method == "POST" else session.delete
                        async with method_func(url, headers=signature_headers, data=data) as response:
                            if response.status in [200, 201, 202]:
                                return await response.json()
                            elif response.status == 429:  # 速率限制
                                retry_after = int(response.headers.get('Retry-After', self.retry_delay * (retry + 1)))
                                logger.warning(f"速率限制，等待 {retry_after} 秒后重试...")
                                await asyncio.sleep(retry_after)
                                continue
                            else:
                                text = await response.text
                                logger.error(f"认证API请求失败: {response.status} - {text}")
                                if retry < self.max_retries - 1:
                                    await asyncio.sleep(self.retry_delay * (retry + 1))
                                    continue
                                return None
                    else:
                        logger.error(f"不支持的请求方法: {method}")
                        return None
            except aiohttp.ClientError as e:
                logger.error(f"认证请求异常: {str(e)}")
                if retry < self.max_retries - 1:
                    await asyncio.sleep(self.retry_delay * (retry + 1))
                    continue
                return None
        
        return None

    # 公共API方法
    async def get_ticker(self, symbol):
        """获取市场24小时统计数据"""
        return await self.public_request("GET", "/api/v1/ticker", {"symbol": symbol})

    async def get_depth(self, symbol, limit=5):
        """获取市场深度数据（推荐使用get_realtime_orderbook）"""
        logger.warning("get_depth方法已过时，建议使用get_realtime_orderbook获取实时数据")
        return await self.get_depth_fallback(symbol, limit)

    async def get_recent_trades(self, symbol, limit=10):
        """获取最近成交记录"""
        return await self.public_request("GET", "/api/v1/trades", {"symbol": symbol, "limit": limit})

    async def get_market_info(self, symbol):
        """获取市场信息"""
        return await self.public_request("GET", "/api/v1/market", {"symbol": symbol})

    async def get_markets(self):
        """获取所有市场信息"""
        return await self.public_request("GET", "/api/v1/markets")

    # 认证API方法
    async def get_account(self):
        """获取账户信息"""
        return await self.authenticated_request("GET", "/api/v1/account", "accountQuery")

    async def get_klines(self, symbol, interval="1h", limit=100):
        """獲取K線數據"""
        endpoint = f"/api/v1/klines"

        # 計算起始時間 (秒)
        current_time = int(time.time())

        # 各間隔對應的秒數
        interval_seconds = {
            "1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800,
            "1h": 3600, "2h": 7200, "4h": 14400, "6h": 21600, "8h": 28800,
            "12h": 43200, "1d": 86400, "3d": 259200, "1w": 604800, "1month": 2592000
        }

        # 計算合適的起始時間
        duration = interval_seconds.get(interval, 3600)
        start_time = current_time - (duration * limit)

        params = {
            "symbol": symbol,
            "interval": interval,
            "startTime": str(start_time)
        }

        return await self.public_request("GET", endpoint, params=params)


    async def get_balances(self):
        """获取账户余额"""
        return await self.authenticated_request("GET", "/api/v1/capital", "balanceQuery")

    async def get_open_orders(self, symbol=None):
        """获取未成交订单"""
        params = {"symbol": symbol} if symbol else {}
        orders = await self.authenticated_request("GET", "/api/v1/orders", "orderQueryAll", params)
        if orders:
            # 更新活跃订单
            self.active_orders = {order['id']: order for order in orders}
        return orders

    async def place_order(self, symbol, side, order_type, quantity=None, price=None, quote_quantity=None, reduce_only=False,
                    time_in_force="GTC"):
        """
        下单（兼容接口）
        
        Args:
            symbol: 交易对符号
            side: 订单方向 (Bid 买入, Ask 卖出)
            order_type: 订单类型 (Market 市价, Limit 限价等)
            quantity: 交易数量
            price: 订单价格 (限价单必填)
            quote_quantity: 交易金额 (市价单可用)
            reduce_only: 是否只减仓
            time_in_force: 订单有效期 (GTC, IOC, FOK)
            
        Returns:
            API下单响应，失败则返回None
        """
        return await self.execute_order(
            symbol=symbol,
            side=side,
            order_type=order_type,
            time_in_force=time_in_force,
            quantity=quantity,
            price=price,
            quote_quantity=quote_quantity,
            reduce_only=reduce_only
        )

    async def cancel_order(self, symbol, order_id=None, client_id=None):
        """取消订单"""
        data = {"symbol": symbol}
        if order_id: data["id"] = order_id

        response = await self.authenticated_request("DELETE", "/api/v1/order", "orderCancel", params=data)
        
        if response and order_id and order_id in self.active_orders:
            # 从活跃订单中移除
            del self.active_orders[order_id]
            
        return response

    async def cancel_all_orders(self, symbol):
        """取消所有订单"""
        data = {"symbol": symbol}
        response = await self.authenticated_request("DELETE", "/api/v1/orders", "orderCancelAll", params=data)
        
        if response:
            # 清空该交易对的活跃订单
            self.active_orders = {
                order_id: order for order_id, order in self.active_orders.items() 
                if order.get('symbol') != symbol
            }
            
        return response

    async def load_market_info(self, symbol):
        """从交易所加载市场参数"""
        market_info = await self.get_market_info(symbol)
        if not market_info:
            logger.error(f"无法获取{symbol}市场信息，使用默认参数")
            return None

        logger.info(f"加载市场信息: {symbol}")

        try:
            # 初始化返回结果
            result = {
                'price_precision': 4,
                'quantity_precision': 3,
                'min_quantity': 0.01,
                'min_notional': 5.0,
                'base_asset': '',
                'quote_asset': ''
            }

            # 解析交易对的基础和报价资产
            if '-' in symbol:
                assets = symbol.split('-')
                result['base_asset'] = assets[0]
                result['quote_asset'] = assets[1]
            elif '_' in symbol:
                assets = symbol.split('_')
                result['base_asset'] = assets[0]
                result['quote_asset'] = assets[1]
            else:
                # 尝试从市场信息中获取
                result['base_asset'] = market_info.get('baseSymbol', '')
                result['quote_asset'] = market_info.get('quoteSymbol', '')

            # 解析价格精度
            if 'filters' in market_info and 'price' in market_info['filters']:
                tick_size = market_info['filters']['price'].get('tickSize', '0.0001')
                result['price_precision'] = len(tick_size.split('.')[1]) if '.' in tick_size else 0
                logger.info(f"价格精度: {result['price_precision']}")

            # 解析数量精度
            if 'filters' in market_info and 'quantity' in market_info['filters']:
                step_size = market_info['filters']['quantity'].get('stepSize', '0.001')
                result['quantity_precision'] = len(step_size.split('.')[1]) if '.' in step_size else 0
                result['min_quantity'] = float(market_info['filters']['quantity'].get('minQuantity', '0.01'))
                logger.info(f"数量精度: {result['quantity_precision']}, 最小数量: {result['min_quantity']}")

            # 解析最小交易金额
            if 'filters' in market_info and 'notional' in market_info['filters']:
                result['min_notional'] = float(market_info['filters']['notional'].get('minNotional', '5.0'))
            logger.info(f"最小交易金额: {result['min_notional']}")

            logger.info(f"基础资产: {result['base_asset']}, 报价资产: {result['quote_asset']}")
            return result

        except Exception as e:
            logger.error(f"解析市场信息时出错: {str(e)}")
            return None

    async def load_symbol_info(self, symbol):
        """加载并设置交易对的信息"""
        info = await self.load_market_info(symbol)
        if info:
            self.symbol = symbol
            self.price_precision = info['price_precision']
            self.quantity_precision = info['quantity_precision']
            self.min_quantity = info['min_quantity']
            self.min_notional = info['min_notional']
            self.base_asset = info['base_asset']
            self.quote_asset = info['quote_asset']
            return True
        return False


    async def get_account_symbol_balances(self, base_asset=None, quote_asset=None):
        """获取账户余额"""
        # 使用实例中存储的资产如果没有提供
        base_asset = base_asset or self.base_asset
        quote_asset = quote_asset or self.quote_asset
        
        if not base_asset or not quote_asset:
            logger.error("未指定基础资产或报价资产")
            return None
            
        balances = await self.get_balances()
        if not balances:
            logger.error("无法获取账户余额")
            return None
            
        base_available = float(balances.get(base_asset, {}).get('available', 0))
        quote_available = float(balances.get(quote_asset, {}).get('available', 0))

        logger.info(f"账户余额: {base_asset}={base_available}, {quote_asset}={quote_available}")
        return {
            "base_available": base_available,
            "quote_available": quote_available
        }

    async def cancel_all_active_orders(self, symbol=None):
        """取消所有活跃订单"""
        symbol = symbol or self.symbol
        if not symbol:
            logger.error("未指定交易对")
            return False
            
        logger.info(f"取消所有{symbol}订单")
        result = await self.cancel_all_orders(symbol)
        if result:
            logger.info("所有订单已取消")
        else:
            logger.error("取消订单失败")
        return result

    async def get_order(self, symbol: str, order_id: Optional[str] = None, client_id: Optional[str] = None):
        """
        获取订单详情
        
        Args:
            symbol: 交易对符号
            order_id: 订单ID
            client_id: 客户端订单ID

        Returns:
            订单详情，失败则返回None
        """
        if not symbol:
            logger.error("交易对不能为空")
            return None
            
        if not order_id and not client_id:
            logger.error("订单ID和客户端订单ID不能同时为空")
            return None
            
        params = {"symbol": symbol}
        if order_id:
            params["id"] = order_id

        response = await self.authenticated_request("GET", "/api/v1/order", "orderQuery", params)
        
        if response and (order_id in self.active_orders or 'id' in response):
            # 更新活跃订单状态
            if 'id' in response:
                self.active_orders[response['id']] = response
            # 如果订单已完成或取消，从活跃订单中移除
            if response.get('status') in ['Filled', 'Canceled', 'Rejected', 'Expired']:
                if order_id in self.active_orders:
                    del self.active_orders[order_id]
                elif 'id' in response and response['id'] in self.active_orders:
                    del self.active_orders[response['id']]
                    
        return response
        
    async def get_order_trades(self, symbol: str, order_id: str):
        """
        获取订单的成交记录
        
        Args:
            symbol: 交易对符号
            order_id: 订单ID
            
        Returns:
            订单成交记录列表，失败则返回None
        """
        if not symbol or not order_id:
            logger.error("交易对和订单ID不能为空")
            return None
            
        params = {"symbol": symbol, "id": order_id}
        return await self.authenticated_request("GET", "/api/v1/orderTrades", "orderTradesQuery", params)
        
    async def get_trade_history(self, symbol: str = None, limit: int = 100):
        """
        获取历史成交记录
        
        Args:
            symbol: 交易对符号 (可选)
            limit: 返回记录数量上限
            
        Returns:
            成交记录列表，失败则返回None
        """
        params = {}
        if symbol:
            params["symbol"] = symbol
        if limit:
            params["limit"] = limit
            
        return await self.authenticated_request("GET", "/api/v1/fills", "fillsQuery", params)
        
    async def get_exchange_time(self):
        """
        获取交易所服务器时间
        
        Returns:
            服务器时间戳（毫秒），失败则返回None
        """
        response = await self.public_request("GET", "/api/v1/time")
        if response and 'timestamp' in response:
            return response['timestamp']
        return None
        
    async def ping_server(self):
        """
        测试API连接
        
        Returns:
            连接成功返回True，否则返回False
        """
        response = await self.public_request("GET", "/api/v1/ping")
        return response is not None

    def validate_quantity(self, quantity: Union[str, float, Decimal]) -> bool:
        """
        验证交易数量是否符合最小数量要求
        
        Args:
            quantity: 交易数量
            
        Returns:
            验证通过返回True，否则返回False
        """
        if isinstance(quantity, str):
            try:
                quantity = Decimal(quantity)
            except:
                logger.error(f"无效的数量格式: {quantity}")
                return False
                
        if quantity < self.min_quantity:
            logger.error(f"交易数量 {quantity} 小于最小数量要求 {self.min_quantity}")
            return False
            
        return True
        
    def validate_notional(self, quantity: Union[str, float, Decimal], price: Union[str, float, Decimal]) -> bool:
        """
        验证交易金额是否符合最小交易金额要求
        
        Args:
            quantity: 交易数量
            price: 交易价格
            
        Returns:
            验证通过返回True，否则返回False
        """
        if isinstance(quantity, str):
            try:
                quantity = Decimal(quantity)
            except:
                logger.error(f"无效的数量格式: {quantity}")
                return False
                
        if isinstance(price, str):
            try:
                price = Decimal(price)
            except:
                logger.error(f"无效的价格格式: {price}")
                return False
                
        notional = quantity * price
        
        if notional < self.min_notional:
            logger.error(f"交易金额 {float(notional)} 小于最小交易金额要求 {self.min_notional}")
            return False
            
        return True
        
    async def calculate_market_buy_quantity(self, symbol: str, quote_amount: float) -> Optional[str]:
        """
        计算市价买入可获得的数量
        
        Args:
            symbol: 交易对符号
            quote_amount: 买入金额 (报价货币)
            
        Returns:
            预计可获得的数量字符串，失败则返回None
        """
        try:
            # 优先使用实时订单簿数据
            order_book = await self.get_realtime_orderbook()
            if not order_book or 'asks' not in order_book:
                logger.error(f"无法获取{symbol}卖单数据")
                return None
                
            quote_amount_decimal = Decimal(str(quote_amount))
            remaining_amount = quote_amount_decimal
            total_quantity = Decimal('0')
            
            for price, qty in order_book['asks']:
                price_decimal = Decimal(str(price))
                qty_decimal = Decimal(str(qty))
                
                if remaining_amount <= Decimal('0'):
                    break
                    
                # 计算当前价格可买入的最大数量
                max_qty_at_price = remaining_amount / price_decimal
                actual_qty = min(max_qty_at_price, qty_decimal)
                
                cost = actual_qty * price_decimal
                remaining_amount -= cost
                total_quantity += actual_qty
                
                if remaining_amount <= Decimal('0'):
                    break
                    
            # 格式化并返回数量
            if total_quantity > Decimal('0'):
                formatted_qty = self.format_quantity(total_quantity, self.quantity_precision)
                # 验证是否满足最小数量要求
                if Decimal(str(formatted_qty)) >= self.min_quantity:
                    return str(formatted_qty)
                else:
                    logger.warning(f"计算出的数量 {formatted_qty} 小于最小数量要求 {self.min_quantity}")
            else:
                logger.warning(f"无法计算买入数量，订单簿深度不足或金额太小")
                
            return None
        except Exception as e:
            logger.error(f"计算市价买入数量出错: {str(e)}")
            return None
        

    def calculate_volatility(self, prices: List[float], window: int = 20) -> float:
        """
        计算波动率

        Args:
            prices: 价格列表
            window: 计算窗口大小

        Returns:
            波动率百分比
        """
        # 优先使用市场客户端的实时波动率计算（基于实时价格数据）
        if self.market_client:
            try:
                return self.market_client.get_volatility(window)
            except Exception as e:
                logger.warning(f"市场客户端波动率计算失败: {e}，使用备用方法")
        
        # 备用计算方法：基于传入的价格列表
        if not prices or len(prices) < window:
            logger.warning(f"价格数据不足，无法计算波动率 (需要{window}个数据点，实际{len(prices) if prices else 0}个)")
            return 0

        try:
            # 使用最近N个价格计算标准差
            recent_prices = prices[-window:]
            returns = np.diff(recent_prices) / recent_prices[:-1]
            volatility = np.std(returns) * 100  # 转换为百分比
            logger.debug(f"使用备用方法计算波动率: {volatility:.4f}%")
            return volatility
        except Exception as e:
            logger.error(f"波动率计算失败: {e}")
            return 0