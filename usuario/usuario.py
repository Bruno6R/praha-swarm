#!/usr/bin/env python3
"""CLI do usuário: escolhe carga e destino e publica a tarefa no Kafka."""
import json
import os
import sys
import uuid
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPICO = "tarefas-transporte"
LIMITE = 2.3
ZONAS = {
    "1": ("Zona Norte", 0.0, 2.0),
    "2": ("Zona Sul", 0.0, -2.0),
    "3": ("Zona Leste", 2.0, 0.0),
    "4": ("Zona Oeste", -2.0, 0.0),
}
CARGAS = {"1": "A", "2": "B"}


def ler_opcao(prompt, validas):
    while True:
        valor = input(prompt).strip().lower()
        if valor in validas:
            return valor
        print("  Opção inválida.")


def ler_coord(nome):
    while True:
        try:
            valor = float(input(f"  {nome} (de -{LIMITE} a {LIMITE}): ").replace(",", "."))
            if -LIMITE <= valor <= LIMITE:
                return valor
        except ValueError:
            pass
        print("  Valor inválido.")


def main():
    usuario = sys.argv[1] if len(sys.argv) > 1 else input("Seu nome: ").strip()
    usuario = usuario or "anonimo"

    try:
        produtor = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            acks="all",
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        )
    except KafkaError as erro:
        sys.exit(f"Não foi possível conectar ao Kafka em {BOOTSTRAP}: {erro}")

    print(f"Olá, {usuario}! Conectado ao Kafka em {BOOTSTRAP}.")
    while True:
        print("\nCargas:   1) Carga A (cilindro)   2) Carga B (caixa)   s) sair")
        opcao = ler_opcao("Carga: ", {"1", "2", "s"})
        if opcao == "s":
            break
        carga = CARGAS[opcao]

        print("Destinos: 1) Zona Norte  2) Zona Sul  3) Zona Leste  4) Zona Oeste  5) Coordenadas X,Y")
        destino = ler_opcao("Destino: ", {"1", "2", "3", "4", "5"})
        if destino == "5":
            x, y = ler_coord("X"), ler_coord("Y")
            nome_destino = f"({x:.2f}, {y:.2f})"
        else:
            nome_destino, x, y = ZONAS[destino]

        tarefa = {
            "id": uuid.uuid4().hex[:8],
            "usuario": usuario,
            "carga": carga,
            "destino": nome_destino,
            "x": x,
            "y": y,
            "criado_em": datetime.now().isoformat(timespec="seconds"),
        }
        try:
            meta = produtor.send(TOPICO, tarefa).get(timeout=10)
            print(f"  ✔ Pedido {tarefa['id']} enviado: carga {carga} -> {nome_destino} "
                  f"(partição {meta.partition}, offset {meta.offset})")
        except KafkaError as erro:
            print(f"  ✘ Falha ao enviar: {erro}")

    produtor.close()


if __name__ == "__main__":
    try:
        main()
    except (KeyboardInterrupt, EOFError):
        print("\nAté logo!")
