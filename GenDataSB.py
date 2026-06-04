# Databricks notebook source

from supabase import create_client
from dotenv import load_dotenv
import os
import random
from datetime import datetime, timezone

# Cargar variables de entorno
load_dotenv()
SUPABASE_URL = os.getenv('SUPABASE_URL')
SUPABASE_KEY = os.getenv('SUPABASE_KEY')

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

# Función para categorizar BMI
def categorize_bmi(bmi):
    if bmi < 18.5:
        return 'Bajo peso'
    elif bmi < 25:
        return 'Normal'
    elif bmi < 30:
        return 'Sobrepeso'
    else:
        return 'Obesidad'

# Generar 20 registros aleatorios
for i in range(20):
    weight = round(random.uniform(50, 120), 1)  # kg
    height_m = round(random.uniform(1.50, 2.0), 2)  # metros
    bmi = round(weight / (height_m**2), 2)
    bmi_cat = categorize_bmi(bmi)
    email = f'user{i+1}@ejemplo.com'
    user_id = f'user_{i+1}'

    record = {
        'user_id': user_id,
        'email': email,
        'weight_kg': weight,
        'height_m': height_m,
        'bmi': bmi,
        'bmi_category': bmi_cat,
        'image_path': None,  # sin imagen
        'created_at': datetime.now(timezone.utc).isoformat()
    }

    try:
        res = supabase.table('users_measurements').insert(record).execute()
        print(f'Registro {i+1} insertado: {email}')
    except Exception as e:
        print(f'Error insertando registro {i+1}: {e}')
