"""Prazo, espaço temporário e eventos JSON para Silver e Gold."""
import json
import os
import shutil
import time
from contextvars import ContextVar
from functools import wraps
from tempfile import gettempdir
from urllib.parse import unquote_plus

contexto_lambda = ContextVar('contexto_lambda', default=None)
gravacoes_permitidas = ContextVar('gravacoes_permitidas', default=None)


class TempoInsuficiente(RuntimeError):
    pass


def registrar_log(evento, camada='gold', **campos):
    contexto = contexto_lambda.get()
    uso = shutil.disk_usage(gettempdir())
    registro = {'evento': evento, 'camada': camada, **campos,
                'tmp_livre_mb': round(uso.free / 1024**2, 2),
                'tmp_usado_mb': round(uso.used / 1024**2, 2)}
    if contexto:
        registro['request_id'] = getattr(contexto, 'aws_request_id', None)
        registro['tempo_restante_ms'] = contexto.get_remaining_time_in_millis()
    print(json.dumps(registro, ensure_ascii=False, allow_nan=False), flush=True)


def verificar_recursos(bytes_previstos=0):
    contexto = contexto_lambda.get()
    if contexto and contexto.get_remaining_time_in_millis() < 60000:
        raise TempoInsuficiente('Reserva de 60 segundos para checkpoint')
    minimo = int(os.environ.get('TMP_MIN_LIVRE_MB', '32')) * 1024**2
    if shutil.disk_usage(gettempdir()).free < minimo + bytes_previstos:
        registrar_log('espaco_temporario_insuficiente', bytes_previstos=bytes_previstos)
        raise TempoInsuficiente('Espaco temporario insuficiente; aumente /tmp antes de retomar')


def acompanhar_etapa(camada):
    def decorar(funcao):
        @wraps(funcao)
        def executar(*args, **kwargs):
            inicio = time.monotonic()
            registrar_log('etapa_inicio', camada, etapa=funcao.__name__)
            try:
                resultado = funcao(*args, **kwargs)
            except Exception as erro:
                # Não registra argumentos nem o texto de erros que pode conter tokens.
                registrar_log('etapa_erro', camada, etapa=funcao.__name__, erro_tipo=type(erro).__name__,
                              duracao_s=round(time.monotonic()-inicio, 3))
                raise
            registrar_log('etapa_fim', camada, etapa=funcao.__name__, duracao_s=round(time.monotonic()-inicio, 3))
            return resultado
        return executar
    return decorar


def chaves_do_evento(evento, bucket):
    chaves = evento.get('chaves_raw')
    if chaves is None and 'Records' in evento:
        chaves = []
        for registro in evento['Records']:
            s3 = registro.get('s3', {})
            if s3.get('bucket', {}).get('name') != bucket:
                raise ValueError('Evento de outro bucket')
            chaves.append(unquote_plus(s3['object']['key']))
    if chaves is not None:
        if not isinstance(chaves, list) or any(not isinstance(k, str) or not k.startswith('raw/')
                                               or not k.lower().endswith('.csv') for k in chaves):
            raise ValueError('chaves_raw deve conter somente chaves CSV de raw/')
        return sorted(set(chaves))
    return None
