
from pymongo import MongoClient
import random
import datetime

cliente = MongoClient("mongodb://localhost:27017/")
db = cliente["tienda_online"]
coleccion = db["productos"]
coleccion.delete_many({})

nombres = ["Zapatos", "Camisa", "Pantalón", "Chaqueta", "Reloj", "Gorra", "Bolso", "Bufanda"]
marcas = ["Nike", "Adidas", "Puma", "Reebok", "Converse"]
categorias = ["Calzado", "Ropa", "Accesorios"]

for i in range(100):
    producto = {
        "nombre": f"{random.choice(nombres)} {i}",
        "marca": random.choice(marcas),
        "categoria": random.choice(categorias),
        "precio": round(random.uniform(10, 500), 2),
        "stock": random.randint(0, 100),
        "tallas_disponibles": random.sample(range(36, 45), k=random.randint(1, 5)),
        "colores": random.sample(["negro", "blanco", "azul", "rojo", "verde"], k=2),
        "disponible": random.choice([True, False]),
        "fecha_registro": datetime.date.today().isoformat()
    }
    coleccion.insert_one(producto)

coleccion.insert_one({
    "nombre": "Lentes de sol",
    "marca": "Rayban",
    "categoria": "Accesorios",
    "precio": 150.0,
    "stock": 20,
    "disponible": True
})

for prod in coleccion.find({"categoria": "Calzado"}):
    print(prod)

coleccion.update_one({"nombre": "Zapatos 0"}, {"$set": {"stock": 99}})
coleccion.delete_one({"nombre": "Zapatos 0"})

filtro1 = {"stock": {"$gt": 50}, "precio": {"$lt": 200}}
for prod in coleccion.find(filtro1):
    print(prod)

filtro2 = {"disponible": True, "marca": {"$in": ["Nike", "Puma"]}}
for prod in coleccion.find(filtro2):
    print(prod)

pipeline1 = [
    {"$group": {"_id": "$categoria", "total": {"$sum": 1}}}
]
for doc in coleccion.aggregate(pipeline1):
    print(doc)

pipeline2 = [
    {"$group": {"_id": "$marca", "precio_promedio": {"$avg": "$precio"}}}
]
for doc in coleccion.aggregate(pipeline2):
    print(doc)

print(coleccion.count_documents({"disponible": True}))
