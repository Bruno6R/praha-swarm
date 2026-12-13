#!/usr/bin/env python3
"""Ponte Kafka -> ROS2.

Consome UMA tarefa por vez do tópico 'tarefas-transporte', publica em
/missao_transporte e só confirma o offset no Kafka quando o ARGoS responde em
/missao_concluida. Se a ponte cair no meio de uma missão, a tarefa é relida
ao reiniciar (at-least-once); o ARGoS descarta IDs duplicados.
"""
import json
import os
import time

import rclpy
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from rclpy.node import Node
from std_msgs.msg import String

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
TOPICO_KAFKA = "tarefas-transporte"
GRUPO = "ponte-ros2"
REENVIO_S = 5.0
LIMITE = 2.3


class PonteKafka(Node):
    def __init__(self):
        super().__init__("ponte_kafka")
        self.pub = self.create_publisher(String, "/missao_transporte", 10)
        self.create_subscription(String, "/missao_concluida", self.ao_concluir, 10)
        self.consumer = KafkaConsumer(
            TOPICO_KAFKA,
            bootstrap_servers=BOOTSTRAP,
            group_id=GRUPO,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=1,
            max_poll_interval_ms=600000,
        )
        self.atual = None
        self.ultimo_envio = 0.0
        self.create_timer(0.5, self.ciclo)
        self.get_logger().info(f"Ponte pronta: Kafka {BOOTSTRAP}, tópico '{TOPICO_KAFKA}', grupo '{GRUPO}'")

    def ciclo(self):
        if self.atual is None:
            self.buscar_proxima()
        if self.atual is not None and time.time() - self.ultimo_envio >= REENVIO_S:
            self.publicar()

    def buscar_proxima(self):
        try:
            lotes = self.consumer.poll(timeout_ms=200, max_records=1)
        except KafkaError as erro:
            self.get_logger().error(f"Kafka indisponível: {erro}")
            return
        for registros in lotes.values():
            for reg in registros:
                tarefa = self.validar(reg.value)
                if tarefa is None:
                    self.get_logger().warn(f"Mensagem inválida descartada (offset {reg.offset})")
                    self.confirmar()
                else:
                    self.atual = tarefa
                    self.ultimo_envio = 0.0
                    self.get_logger().info(
                        f"Nova tarefa {tarefa['id']} de {tarefa['usuario']}: "
                        f"carga {tarefa['carga']} -> {tarefa['destino']}")

    @staticmethod
    def validar(bruto):
        try:
            tarefa = json.loads(bruto.decode("utf-8"))
            if tarefa["carga"] not in ("A", "B"):
                return None
            tarefa["id"] = str(tarefa["id"]).replace("|", "")
            tarefa["x"] = max(-LIMITE, min(LIMITE, float(tarefa["x"])))
            tarefa["y"] = max(-LIMITE, min(LIMITE, float(tarefa["y"])))
            tarefa.setdefault("usuario", "?")
            tarefa.setdefault("destino", f"({tarefa['x']:.2f}, {tarefa['y']:.2f})")
            return tarefa
        except (ValueError, KeyError, TypeError, AttributeError):
            return None

    def publicar(self):
        t = self.atual
        msg = String()
        msg.data = f"{t['id']}|{t['carga']}|{t['x']:.3f}|{t['y']:.3f}"
        if self.ultimo_envio == 0.0:
            self.get_logger().info(f"Publicando em /missao_transporte: {msg.data}")
        self.pub.publish(msg)
        self.ultimo_envio = time.time()

    def ao_concluir(self, msg):
        if self.atual is None or msg.data != self.atual["id"]:
            return
        self.get_logger().info(f"Tarefa {msg.data} concluída pelo enxame; confirmando offset no Kafka")
        self.atual = None
        self.confirmar()

    def confirmar(self):
        try:
            self.consumer.commit()
        except KafkaError as erro:
            self.get_logger().error(f"Falha ao confirmar offset: {erro}")


def main():
    rclpy.init()
    no = PonteKafka()
    try:
        rclpy.spin(no)
    except KeyboardInterrupt:
        pass
    finally:
        no.consumer.close(autocommit=False)
        no.destroy_node()
        if rclpy.ok():
            rclpy.shutdown()


if __name__ == "__main__":
    main()
