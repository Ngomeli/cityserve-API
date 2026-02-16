# app.py
import hashlib
import json
import threading
from datetime import datetime
from typing import Dict, Any

from flask import Flask, request, jsonify, url_for, make_response
from flask_sqlalchemy import SQLAlchemy
from flask_sock import Sock

# ----------------------- App & DB setup -----------------------
app = Flask(__name__)
app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///cityserve.db'
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False
app.config['JSON_SORT_KEYS'] = False

# Optional: set a global Cache-Control for static-like endpoints (can be overridden per-response)
DEFAULT_CACHE_CONTROL = 'public, max-age=60'

# API version prefix
API_PREFIX = '/api/v1'

# Versioning/Deprecation sample headers (Sunset: RFC 8594)
API_SUNSET = None  # e.g., 'Sun, 31 Dec 2027 23:59:59 GMT'
API_LINK_UPGRADE = '<https://example.com/docs/api/v2/migration>; rel="sunset"'

db = SQLAlchemy(app)
sock = Sock(app)

# ----------------------- Model -----------------------
class Service(db.Model):
    __tablename__ = 'services'
    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(120), nullable=False)
    category = db.Column(db.String(50), nullable=False)  # library, park, clinic
    address = db.Column(db.String(200))
    lat = db.Column(db.Float)
    lng = db.Column(db.Float)
    phone = db.Column(db.String(40))
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)

    def to_dict(self) -> Dict[str, Any]:
        return {
            'id': self.id,
            'name': self.name,
            'category': self.category,
            'address': self.address,
            'lat': self.lat,
            'lng': self.lng,
            'phone': self.phone,
            'updated_at': self.updated_at.isoformat() + 'Z' if self.updated_at else None,
        }

def compute_etag(service: Service) -> str:
    # strong ETag derived from representation
    rep = f"{service.id}|{service.name}|{service.category}|{service.address}|{service.lat}|{service.lng}|{service.phone}|{service.updated_at.timestamp() if service.updated_at else ''}"
    return 'W/"' + hashlib.sha256(rep.encode('utf-8')).hexdigest() + '"'

with app.app_context():
    db.create_all()

# ----------------------- WebSocket broadcasting -----------------------
clients = set()
clients_lock = threading.Lock()

@sock.route(f"{API_PREFIX}/updates")
def updates(ws):
    with clients_lock:
        clients.add(ws)
    try:
        while True:
            msg = ws.receive()
            if msg is None:
                break
    finally:
        with clients_lock:
            clients.discard(ws)

def broadcast(event: str, data: Dict[str, Any]):
    dead = []
    message = json.dumps({
        'event': event,
        'data': data,
        'sent_at': datetime.utcnow().isoformat() + 'Z'
    })
    with clients_lock:
        for ws in list(clients):
            try:
                ws.send(message)
            except Exception:
                dead.append(ws)
        for d in dead:
            clients.discard(d)

# ----------------------- Helpers -----------------------
def apply_common_headers(resp):
    resp.headers['Cache-Control'] = DEFAULT_CACHE_CONTROL
    if API_SUNSET:
        resp.headers['Sunset'] = API_SUNSET
        if API_LINK_UPGRADE:
            resp.headers.add('Link', API_LINK_UPGRADE)
    return resp

# ----------------------- REST Endpoints -----------------------
@app.get(f"{API_PREFIX}/services")
def list_services():
    try:
        limit = int(request.args.get('limit', 50))
        offset = int(request.args.get('offset', 0))
    except ValueError:
        return jsonify({'error': 'limit and offset must be integers'}), 400

    q = Service.query.order_by(Service.id.asc())
    total = q.count()
    items = q.offset(offset).limit(limit).all()

    resp = make_response(jsonify({
        'items': [s.to_dict() for s in items],
        'count': len(items),
        'total': total,
        'limit': limit,
        'offset': offset,
    }), 200)
    return apply_common_headers(resp)

@app.post(f"{API_PREFIX}/services")
def create_service():
    data = request.get_json(silent=True) or {}
    name = (data.get('name') or '').strip()
    category = (data.get('category') or '').strip()
    if not name or not category:
        return jsonify({'error': 'name and category are required'}), 400

    s = Service(
        name=name,
        category=category,
        address=data.get('address'),
        lat=data.get('lat'),
        lng=data.get('lng'),
        phone=data.get('phone'),
    )
    db.session.add(s)
    db.session.commit()
    db.session.refresh(s)

    # Broadcast real-time notification
    try:
        broadcast('service.created', s.to_dict())
    except Exception:
        pass

    resp = make_response(jsonify(s.to_dict()), 201)
    resp.headers['Location'] = url_for('get_service', service_id=s.id, _external=True)
    return apply_common_headers(resp)

@app.get(f"{API_PREFIX}/services/<int:service_id>")
def get_service(service_id: int):
    s = Service.query.get_or_404(service_id)
    etag = compute_etag(s)

    # Conditional GET using If-None-Match
    inm = request.headers.get('If-None-Match')
    if inm and inm == etag:
        resp = make_response('', 304)
        resp.headers['ETag'] = etag
        return apply_common_headers(resp)

    resp = make_response(jsonify(s.to_dict()), 200)
    resp.headers['ETag'] = etag
    resp.headers['Cache-Control'] = 'public, max-age=60'
    return apply_common_headers(resp)

@app.put(f"{API_PREFIX}/services/<int:service_id>")
def update_service(service_id: int):
    s = Service.query.get_or_404(service_id)
    data = request.get_json(silent=True) or {}

    # Optional optimistic concurrency (If-Match)
    if_match = request.headers.get('If-Match')
    current_etag = compute_etag(s)
    if if_match and if_match != current_etag:
        return jsonify({'error': 'ETag mismatch'}), 412  # Precondition Failed

    name = (data.get('name') or '').strip()
    category = (data.get('category') or '').strip()
    if not name or not category:
        return jsonify({'error': 'name and category are required'}), 400

    s.name = name
    s.category = category
    s.address = data.get('address')
    s.lat = data.get('lat')
    s.lng = data.get('lng')
    s.phone = data.get('phone')
    s.updated_at = datetime.utcnow()
    db.session.commit()

    try:
        broadcast('service.updated', s.to_dict())
    except Exception:
        pass

    resp = make_response(jsonify(s.to_dict()), 200)
    resp.headers['ETag'] = compute_etag(s)
    return apply_common_headers(resp)

@app.delete(f"{API_PREFIX}/services/<int:service_id>")
def delete_service(service_id: int):
    s = Service.query.get_or_404(service_id)
    db.session.delete(s)
    db.session.commit()

    try:
        broadcast('service.deleted', {'id': service_id})
    except Exception:
        pass

    resp = make_response('', 204)
    return apply_common_headers(resp)

# ----------------------- GraphQL (Ariadne) -----------------------
from ariadne import QueryType, make_executable_schema, gql, graphql_sync
from ariadne.constants import ExplorerGraphiQL

type_defs = gql('''
    type Service {
        id: ID!
        name: String!
        category: String!
        address: String
        lat: Float
        lng: Float
        phone: String
        updated_at: String
    }

    type ServiceList {
        items: [Service!]!
        count: Int!
        total: Int!
        limit: Int!
        offset: Int!
    }

    type Query {
        services(limit: Int = 50, offset: Int = 0, category: String): ServiceList!
        service(id: ID!): Service
    }
''')

query = QueryType()

@query.field('services')
def resolve_services(*_, limit=50, offset=0, category=None):
    q = Service.query
    if category:
        q = q.filter(Service.category == category)
    q = q.order_by(Service.id.asc())
    total = q.count()
    items = q.offset(offset).limit(limit).all()
    return {
        'items': [s.to_dict() for s in items],
        'count': len(items),
        'total': total,
        'limit': limit,
        'offset': offset,
    }

@query.field('service')
def resolve_service(*_, id):
    s = Service.query.get(id)
    return s.to_dict() if s else None

schema = make_executable_schema(type_defs, query)

@app.route(f"{API_PREFIX}/graphql", methods=['GET'])
def graphql_playground():
    # Serve GraphiQL (Explorer)
    html = ExplorerGraphiQL().html(None)
    return html, 200, {"Content-Type": "text/html"}

@app.route(f"{API_PREFIX}/graphql", methods=['POST'])
def graphql_server():
    data = request.get_json()
    success, result = graphql_sync(
        schema,
        data,
        context_value={'request': request},
    )
    status_code = 200 if 'errors' not in result else 400
    resp = make_response(jsonify(result), status_code)
    return apply_common_headers(resp)

# ----------------------- Root -----------------------
@app.get('/')
def root():
    return jsonify({
        'message': 'CityServe API',
        'version': 'v1',
        'resources': {
            'list_services': f'{API_PREFIX}/services',
            'graphql': f'{API_PREFIX}/graphql',
            'ws_updates': f'{API_PREFIX}/updates'
        }
    })

if __name__ == '__main__':
    # Dev server
    app.run(debug=True)