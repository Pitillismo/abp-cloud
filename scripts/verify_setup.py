#!/usr/bin/env python3
"""
Script para verificar que el setup esté completo
"""
import os
import sys


def check_required_files():
    """Verificar que los archivos esenciales existan"""
    required_files = [
        "data/bronze/ejemplo.csv",
        "docker-compose.yml",
        "etl/pipeline_secure.py",
        "sql/postgres_init.sql"
    ]

    missing_files = []
    for file_path in required_files:
        if not os.path.exists(file_path):
            missing_files.append(file_path)

    return missing_files


def main():
    print("🔍 Verificando setup del proyecto...")

    missing = check_required_files()

    if missing:
        print("❌ Archivos faltantes:")
        for file in missing:
            print(f"   - {file}")
        print("\n💡 Por favor, asegúrate de que todos los archivos existan")
        return False
    else:
        print("✅ Todos los archivos esenciales están presentes")

        # Verificar contenido del archivo de ejemplo
        try:
            with open("data/bronze/ejemplo.csv", "r") as f:
                lines = f.readlines()
                if len(lines) > 1:
                    print(f"✅ Archivo de ejemplo tiene {len(lines) - 1} registros de datos")
                else:
                    print("⚠️  Archivo de ejemplo parece estar vacío o tener solo encabezados")
        except Exception as e:
            print(f"❌ Error leyendo archivo de ejemplo: {e}")
            return False

        return True


if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)