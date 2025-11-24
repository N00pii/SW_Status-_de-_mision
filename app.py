import eventlet
eventlet.monkey_patch()
import sqlite3
from flask import Flask, jsonify, request, Response, render_template
from flask_socketio import SocketIO, emit
import time
import threading
import json

app = Flask(__name__)
app.config['SECRET_KEY'] = 'secreto_starlaunch'
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='eventlet')
DB_NAME = "starlaunch.db"


def get_db_connection():
    conn = sqlite3.connect(DB_NAME)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():

    conn = get_db_connection()
    c = conn.cursor()
    
    c.execute('''
        CREATE TABLE IF NOT EXISTS missions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            status TEXT NOT NULL,
            flight_plan TEXT
        )
    ''')
    
    c.execute('''
        CREATE TABLE IF NOT EXISTS telemetry_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mission_id INTEGER,
            timestamp REAL,
            altitude REAL,
            speed REAL,
            fuel INTEGER,
            status TEXT,
            FOREIGN KEY(mission_id) REFERENCES missions(id)
        )
    ''')
    
    c.execute('SELECT count(*) FROM missions')
    if c.fetchone()[0] == 0:
        c.execute("INSERT INTO missions (name, status, flight_plan) VALUES (?, ?, ?)",
                  ('Odyssey One', 'Pre-Launch', 'Orbita terrestre baja'))
        print("Misión de prueba 'Odyssey One' creada.")

    conn.commit()
    conn.close()
    print("Base de datos inicializada correctamente.")

@app.route('/api/missions', methods=['GET'])
def get_missions():

    conn = get_db_connection()
    missions = conn.execute('SELECT * FROM missions').fetchall()
    conn.close()

    missions_list = [dict(ix) for ix in missions]
    return jsonify(missions_list)

@app.route('/api/missions/<int:id>', methods=['GET'])
def get_mission(id):

    conn = get_db_connection()
    mission = conn.execute('SELECT * FROM missions WHERE id = ?', (id,)).fetchone()
    conn.close()
    
    if mission is None:
        return jsonify({'error': 'Misión no encontrada'}), 404
        
    return jsonify(dict(mission))

@app.route('/api/missions', methods=['POST'])
def create_mission():
    
    new_mission = request.json
    
    if not new_mission or 'name' not in new_mission:
        return jsonify({'error': 'Falta el nombre de la misión'}), 400

    name = new_mission['name']
    status = new_mission.get('status', 'Planned')
    flight_plan = new_mission.get('flight_plan', 'N/A')

    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute('INSERT INTO missions (name, status, flight_plan) VALUES (?, ?, ?)',
                   (name, status, flight_plan))
    conn.commit()
    new_id = cursor.lastrowid
    conn.close()

    return jsonify({'id': new_id, 'message': 'Misión creada exitosamente'}), 201


def simulation_thread():
    
    import random
    time.sleep(2)
    print("--> 🚀 Simulador de telemetría INICIADO")
    
    mission_id = 1
    altitude = 0
    speed = 0
    fuel = 100
    
    while True:
        altitude += random.uniform(10, 50)
        speed += random.uniform(100, 500)
        fuel -= random.uniform(0.1, 0.5)
        status = "Ascending" if fuel > 0 else "Orbit"
        
        try:
            with sqlite3.connect(DB_NAME) as conn:
                conn.execute('''INSERT INTO telemetry_logs 
                                (mission_id, timestamp, altitude, speed, fuel, status) 
                                VALUES (?, ?, ?, ?, ?, ?)''',
                             (mission_id, time.time(), altitude, speed, fuel, status))
        except Exception as e:
            print(f"Error simulador: {e}")
            
        time.sleep(1)

@app.route('/api/telemetry/stream')
def telemetry_stream():
    
    def generate():
        last_id = 0
        while True:
            conn = get_db_connection()
            logs = conn.execute('SELECT * FROM telemetry_logs WHERE id > ? ORDER BY id ASC', (last_id,)).fetchall()
            conn.close()
            
            if logs:
                for log in logs:
                    last_id = log['id']
                    data = dict(log)
                    yield f"data: {json.dumps(data)}\n\n"
            
            time.sleep(0.5)

    return Response(generate(), mimetype='text/event-stream')


@app.route('/')
def index():
    
    return render_template('index.html')

@socketio.on('connect')
def handle_connect():
    print('Cliente conectado al WebSocket')

@socketio.on('new_message')
def handle_new_message(data):
    
    print(f"Mensaje recibido: {data}")
    emit('broadcast_message', data, broadcast=True)

if __name__ == '__main__':
    init_db()
    
    sim_thread = threading.Thread(target=simulation_thread)
    sim_thread.daemon = True
    sim_thread.start()
    socketio.run(app, debug=True, port=5000)