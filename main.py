"""
Дурак: Проклятие Фараона - Backend
FastAPI + WebSocket + Redis
"""

import os
import json
import random
import asyncio
from typing import Dict, List, Optional
from datetime import datetime

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import redis.asyncio as redis

# ==================== КОНФИГУРАЦИЯ ====================
app = FastAPI(title="Durak Pharaoh API")

# CORS настройки
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # В продакшене указать конкретный домен
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Redis подключение
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
redis_client = None

# Хранилище активных WebSocket соединений
active_connections: Dict[str, WebSocket] = {}
client_rooms: Dict[str, str] = {}  # client_id -> room_code

# ==================== КОНСТАНТЫ ИГРЫ ====================
SUITS = ['hearts', 'diamonds', 'clubs', 'spades']
VALUES = ['6', '7', '8', '9', '10', 'J', 'Q', 'K', 'A']

MEME_CARDS = [
    {'is_meme': True, 'meme_type': 'pharaoh_curse', 'name': 'Проклятие Фараона'},
    {'is_meme': True, 'meme_type': 'scarab', 'name': 'Жук-Скарабей'},
    {'is_meme': True, 'meme_type': 'ra_eye', 'name': 'Око Ра'},
    {'is_meme': True, 'meme_type': 'sandstorm', 'name': 'Песчаная Буря'},
    {'is_meme': True, 'meme_type': 'anubis', 'name': 'Анубис'},
    {'is_meme': True, 'meme_type': 'pyramid_shield', 'name': 'Щит Пирамиды'},
]

RANDOM_EVENTS = ['eclipse', 'sandstorm', 'cleopatra_gift', 'mummy_curse']

# ==================== STARTUP/SHUTDOWN ====================
@app.on_event("startup")
async def startup():
    global redis_client
    redis_client = await redis.from_url(REDIS_URL, decode_responses=True)
    print("✅ Подключено к Redis")

@app.on_event("shutdown")
async def shutdown():
    if redis_client:
        await redis_client.close()
    print("❌ Отключено от Redis")

# ==================== ENDPOINTS ====================
@app.get("/health")
async def health_check():
    """Проверка работоспособности сервера"""
    return {"status": "ok", "timestamp": datetime.now().isoformat()}

@app.websocket("/ws/{client_id}")
async def websocket_endpoint(websocket: WebSocket, client_id: str):
    """Основное WebSocket подключение"""
    await websocket.accept()
    active_connections[client_id] = websocket
    
    try:
        while True:
            # Получаем сообщение от клиента
            data = await websocket.receive_text()
            message = json.loads(data)
            
            # Обрабатываем сообщение
            await handle_client_message(client_id, message, websocket)
            
    except WebSocketDisconnect:
        print(f"❌ Клиент {client_id} отключился")
        await handle_disconnect(client_id)
    except Exception as e:
        print(f"⚠️ Ошибка WebSocket: {e}")
        await handle_disconnect(client_id)
    finally:
        if client_id in active_connections:
            del active_connections[client_id]

# ==================== ОБРАБОТКА СООБЩЕНИЙ ====================
async def handle_client_message(client_id: str, message: dict, websocket: WebSocket):
    """Обработка входящих сообщений от клиента"""
    msg_type = message.get('type')
    
    try:
        if msg_type == 'create_room':
            await create_room(client_id, message, websocket)
        
        elif msg_type == 'join_room':
            await join_room(client_id, message, websocket)
        
        elif msg_type == 'make_move':
            await make_move(client_id, message, websocket)
        
        elif msg_type == 'use_meme_card':
            await use_meme_card(client_id, message, websocket)
        
        else:
            await send_error(websocket, "Неизвестный тип сообщения")
    
    except Exception as e:
        print(f"⚠️ Ошибка обработки сообщения: {e}")
        await send_error(websocket, f"Ошибка: {str(e)}")

# ==================== СОЗДАНИЕ КОМНАТЫ ====================
async def create_room(client_id: str, message: dict, websocket: WebSocket):
    """Создание новой игровой комнаты"""
    player_name = sanitize_name(message.get('player_name', 'Игрок'))
    
    # Генерируем уникальный 6-значный код
    room_code = await generate_room_code()
    
    # Создаем данные комнаты
    room_data = {
        'players': [{'id': client_id, 'name': player_name}],
        'game_state': None,
        'created_at': datetime.now().isoformat()
    }
    
    # Сохраняем в Redis с TTL 2 часа (7200 секунд)
    await redis_client.setex(
        f"room:{room_code}",
        7200,
        json.dumps(room_data)
    )
    
    # Сохраняем связь клиент-комната
    client_rooms[client_id] = room_code
    
    # Отправляем ответ
    await websocket.send_json({
        'type': 'room_created',
        'room_code': room_code
    })
    
    print(f"✅ Создана комната {room_code} игроком {player_name}")

# ==================== ПОДКЛЮЧЕНИЕ К КОМНАТЕ ====================
async def join_room(client_id: str, message: dict, websocket: WebSocket):
    """Подключение к существующей комнате"""
    room_code = message.get('room_code')
    player_name = sanitize_name(message.get('player_name', 'Игрок'))
    
    # Проверяем существование комнаты
    room_key = f"room:{room_code}"
    room_json = await redis_client.get(room_key)
    
    if not room_json:
        await send_error(websocket, "Комната не найдена")
        return
    
    room_data = json.loads(room_json)
    
    # Проверяем, что комната не полная
    if len(room_data['players']) >= 2:
        await send_error(websocket, "Комната заполнена")
        return
    
    # Добавляем игрока
    room_data['players'].append({'id': client_id, 'name': player_name})
    
    # Обновляем комнату
    await redis_client.setex(room_key, 7200, json.dumps(room_data))
    
    # Сохраняем связь клиент-комната
    client_rooms[client_id] = room_code
    
    # Уведомляем обоих игроков
    await broadcast_to_room(room_code, {
        'type': 'player_joined',
        'players': room_data['players'],
        'players_count': len(room_data['players'])
    })
    
    print(f"✅ Игрок {player_name} присоединился к комнате {room_code}")
    
    # Если 2 игрока, запускаем игру через 3 секунды
    if len(room_data['players']) == 2:
        await asyncio.sleep(3)
        await start_game(room_code)

# ==================== ЗАПУСК ИГРЫ ====================
async def start_game(room_code: str):
    """Инициализация и запуск игры"""
    room_key = f"room:{room_code}"
    room_json = await redis_client.get(room_key)
    
    if not room_json:
        return
    
    room_data = json.loads(room_json)
    
    # Создаем колоду
    deck = create_deck()
    random.shuffle(deck)
    
    # Определяем козырь
    trump_card = deck.pop()
    trump = trump_card['suit']
    
    # Раздаем карты
    player1_cards = [deck.pop() for _ in range(6)]
    player2_cards = [deck.pop() for _ in range(6)]
    
    # Создаем игровое состояние
    game_state = {
        'deck': deck,
        'deck_count': len(deck),
        'trump': trump,
        'trump_card': trump_card,
        'players': room_data['players'],
        'player_cards': {
            room_data['players'][0]['id']: player1_cards,
            room_data['players'][1]['id']: player2_cards
        },
        'table': [],
        'current_player': room_data['players'][0]['name'],
        'is_defender': False,
        'meme_cards_used': {},
        'shields_active': {}
    }
    
    room_data['game_state'] = game_state
    await redis_client.setex(room_key, 7200, json.dumps(room_data))
    
    # Отправляем игровое состояние каждому игроку
    for player in room_data['players']:
        player_id = player['id']
        if player_id in active_connections:
            await active_connections[player_id].send_json({
                'type': 'game_started',
                'game_state': get_player_view(game_state, player_id)
            })
    
    print(f"🎮 Игра в комнате {room_code} началась!")
    
    # Запускаем систему случайных событий
    asyncio.create_task(random_events_loop(room_code))

# ==================== СОЗДАНИЕ КОЛОДЫ ====================
def create_deck() -> List[dict]:
    """Создание колоды из 36 карт + 6 мем-карт"""
    deck = []
    
    # Стандартные карты
    for suit in SUITS:
        for value in VALUES:
            deck.append({
                'suit': suit,
                'value': value,
                'is_meme': False
            })
    
    # Мем-карты
    deck.extend(MEME_CARDS.copy())
    
    return deck

# ==================== ХОД ИГРОКА ====================
async def make_move(client_id: str, message: dict, websocket: WebSocket):
    """Обработка хода игрока"""
    room_code = message.get('room_code')
    move_type = message.get('move_type')
    
    room_key = f"room:{room_code}"
    room_json = await redis_client.get(room_key)
    
    if not room_json:
        await send_error(websocket, "Комната не найдена")
        return
    
    room_data = json.loads(room_json)
    game_state = room_data['game_state']
    
    # Проверяем очередь хода
    current_player_id = next(
        p['id'] for p in game_state['players'] 
        if p['name'] == game_state['current_player']
    )
    
    if client_id != current_player_id:
        await send_error(websocket, "Не ваш ход")
        return
    
    # Обрабатываем тип хода
    if move_type == 'play_card':
        card = message.get('card')
        await play_card(room_code, client_id, card, game_state, room_data)
    
    elif move_type == 'take_cards':
        await take_cards(room_code, client_id, game_state, room_data)
    
    elif move_type == 'pass':
        await pass_turn(room_code, game_state, room_data)

async def play_card(room_code: str, client_id: str, card: dict, game_state: dict, room_data: dict):
    """Разыгрывание карты"""
    player_cards = game_state['player_cards'][client_id]
    
    # Проверяем наличие карты
    card_index = find_card_index(player_cards, card)
    if card_index == -1:
        return
    
    # Удаляем карту из руки
    player_cards.pop(card_index)
    
    # Добавляем на стол
    if game_state['is_defender']:
        # Защита
        last_pair = game_state['table'][-1]
        last_pair['defense'] = card
    else:
        # Атака
        game_state['table'].append({'attack': card, 'defense': None})
    
    # Проверяем победу
    if len(player_cards) == 0 and game_state['deck_count'] == 0:
        await end_game(room_code, client_id, room_data)
        return
    
    # Переключаем ход
    switch_turn(game_state)
    
    # Сохраняем и отправляем обновление
    await update_and_broadcast(room_code, room_data, game_state)

async def take_cards(room_code: str, client_id: str, game_state: dict, room_data: dict):
    """Взять карты со стола"""
    player_cards = game_state['player_cards'][client_id]
    
    # Забираем все карты со стола
    for pair in game_state['table']:
        player_cards.append(pair['attack'])
        if pair['defense']:
            player_cards.append(pair['defense'])
    
    game_state['table'] = []
    
    # Переключаем ход
    switch_turn(game_state)
    
    await update_and_broadcast(room_code, room_data, game_state)

async def pass_turn(room_code: str, game_state: dict, room_data: dict):
    """Пас - все карты биты"""
    # Очищаем стол
    game_state['table'] = []
    
    # Раздаем карты до 6
    for player_id in game_state['player_cards']:
        while len(game_state['player_cards'][player_id]) < 6 and game_state['deck']:
            game_state['player_cards'][player_id].append(game_state['deck'].pop())
    
    game_state['deck_count'] = len(game_state['deck'])
    
    # Переключаем ход
    switch_turn(game_state)
    
    await update_and_broadcast(room_code, room_data, game_state)

# ==================== МЕМ-КАРТЫ ====================
async def use_meme_card(client_id: str, message: dict, websocket: WebSocket):
    """Использование мем-карты"""
    room_code = message.get('room_code')
    card_type = message.get('card_type')
    
    room_key = f"room:{room_code}"
    room_json = await redis_client.get(room_key)
    
    if not room_json:
        return
    
    room_data = json.loads(room_json)
    game_state = room_data['game_state']
    
    # Находим мем-карту в руке
    player_cards = game_state['player_cards'][client_id]
    card_index = next((i for i, c in enumerate(player_cards) if c.get('is_meme') and c.get('meme_type') == card_type), -1)
    
    if card_index == -1:
        return
    
    # Удаляем карту
    player_cards.pop(card_index)
    
    # Применяем эффект
    opponent_id = next(p['id'] for p in game_state['players'] if p['id'] != client_id)
    
    if card_type == 'pharaoh_curse':
        # Обмен козырями
        await swap_trumps(client_id, opponent_id, game_state)
    
    elif card_type == 'scarab':
        # Кража карты
        await steal_card(client_id, opponent_id, game_state)
    
    elif card_type == 'sandstorm':
        # Противник теряет карту
        opponent_cards = game_state['player_cards'][opponent_id]
        if opponent_cards:
            opponent_cards.pop(random.randint(0, len(opponent_cards) - 1))
    
    elif card_type == 'pyramid_shield':
        # Активация щита
        game_state['shields_active'][client_id] = True
    
    await update_and_broadcast(room_code, room_data, game_state)

async def swap_trumps(player1_id: str, player2_id: str, game_state: dict):
    """Обмен козырными картами"""
    trump = game_state['trump']
    
    p1_trumps = [c for c in game_state['player_cards'][player1_id] if c.get('suit') == trump]
    p2_trumps = [c for c in game_state['player_cards'][player2_id] if c.get('suit') == trump]
    
    # Удаляем козыри
    game_state['player_cards'][player1_id] = [c for c in game_state['player_cards'][player1_id] if c.get('suit') != trump]
    game_state['player_cards'][player2_id] = [c for c in game_state['player_cards'][player2_id] if c.get('suit') != trump]
    
    # Меняем местами
    game_state['player_cards'][player1_id].extend(p2_trumps)
    game_state['player_cards'][player2_id].extend(p1_trumps)

async def steal_card(thief_id: str, victim_id: str, game_state: dict):
    """Кража случайной карты"""
    victim_cards = game_state['player_cards'][victim_id]
    if victim_cards:
        stolen = victim_cards.pop(random.randint(0, len(victim_cards) - 1))
        game_state['player_cards'][thief_id].append(stolen)

# ==================== СЛУЧАЙНЫЕ СОБЫТИЯ ====================
async def random_events_loop(room_code: str):
    """Цикл случайных событий"""
    while True:
        await asyncio.sleep(random.randint(60, 90))
        
        # Проверяем, существует ли еще комната
        room_key = f"room:{room_code}"
        room_json = await redis_client.get(room_key)
        
        if not room_json:
            break
        
        # Генерируем событие
        event_type = random.choice(RANDOM_EVENTS)
        duration = 8 if event_type == 'eclipse' else 30
        
        await broadcast_to_room(room_code, {
            'type': 'random_event',
            'event_type': event_type,
            'duration': duration
        })

# ==================== ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ====================
def switch_turn(game_state: dict):
    """Переключение хода"""
    current_idx = next(i for i, p in enumerate(game_state['players']) if p['name'] == game_state['current_player'])
    next_idx = (current_idx + 1) % 2
    game_state['current_player'] = game_state['players'][next_idx]['name']
    game_state['is_defender'] = not game_state['is_defender']

def get_player_view(game_state: dict, player_id: str) -> dict:
    """Получить вид игры для конкретного игрока"""
    opponent_id = next(p['id'] for p in game_state['players'] if p['id'] != player_id)
    
    return {
        'player_cards': game_state['player_cards'][player_id],
        'opponent_cards_count': len(game_state['player_cards'][opponent_id]),
        'table': game_state['table'],
        'trump': game_state['trump'],
        'trump_card': game_state['trump_card'],
        'deck_count': game_state['deck_count'],
        'current_player': game_state['current_player'],
        'is_defender': game_state['is_defender']
    }

def find_card_index(cards: List[dict], target: dict) -> int:
    """Найти индекс карты"""
    for i, card in enumerate(cards):
        if card.get('is_meme'):
            if card.get('meme_type') == target.get('meme_type'):
                return i
        elif card.get('suit') == target.get('suit') and card.get('value') == target.get('value'):
            return i
    return -1

async def generate_room_code() -> str:
    """Генерация уникального 6-значного кода"""
    while True:
        code = str(random.randint(100000, 999999))
        exists = await redis_client.exists(f"room:{code}")
        if not exists:
            return code

def sanitize_name(name: str) -> str:
    """Очистка имени игрока"""
    name = name.strip()[:20]
    return name if name else "Игрок"

async def broadcast_to_room(room_code: str, message: dict):
    """Отправка сообщения всем игрокам в комнате"""
    room_key = f"room:{room_code}"
    room_json = await redis_client.get(room_key)
    
    if not room_json:
        return
    
    room_data = json.loads(room_json)
    
    for player in room_data['players']:
        player_id = player['id']
        if player_id in active_connections:
            try:
                await active_connections[player_id].send_json(message)
            except:
                pass

async def update_and_broadcast(room_code: str, room_data: dict, game_state: dict):
    """Обновление игры и отправка всем"""
    room_data['game_state'] = game_state
    await redis_client.setex(f"room:{room_code}", 7200, json.dumps(room_data))
    
    for player in room_data['players']:
        player_id = player['id']
        if player_id in active_connections:
            await active_connections[player_id].send_json({
                'type': 'move_made',
                'game_state': get_player_view(game_state, player_id)
            })

async def end_game(room_code: str, winner_id: str, room_data: dict):
    """Завершение игры"""
    winner_name = next(p['name'] for p in room_data['players'] if p['id'] == winner_id)
    
    await broadcast_to_room(room_code, {
        'type': 'game_over',
        'winner': winner_name
    })

async def send_error(websocket: WebSocket, message: str):
    """Отправка ошибки"""
    await websocket.send_json({
        'type': 'error',
        'message': message
    })

async def handle_disconnect(client_id: str):
    """Обработка отключения клиента"""
    if client_id in client_rooms:
        room_code = client_rooms[client_id]
        await broadcast_to_room(room_code, {
            'type': 'player_disconnected',
            'message': 'Противник отключился'
        })
        del client_rooms[client_id]

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)