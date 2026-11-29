"""Contrato compartilhado pelas dashboards; não consulta serviços externos."""
import json
import math
import re
from datetime import date, datetime

from resumos_gold import estado_por_categoria, piores_recursos

VERSAO_CONTRATO = 1
ESTADOS = {'normal', 'atencao', 'critico'}


def exigir(condicao, mensagem):
    if not condicao:
        raise ValueError('Resumo Gold invalido: ' + mensagem)


def instante(valor):
    exigir(isinstance(valor, str) and valor.endswith('Z'), 'timestamp deve ser ISO UTC')
    try:
        datetime.fromisoformat(valor.replace('Z', '+00:00'))
    except ValueError as erro:
        raise ValueError('Resumo Gold invalido: timestamp') from erro


def numero(valor):
    return type(valor) in (int, float) and math.isfinite(valor)


def validar_resumo(documento):
    exigir(isinstance(documento, dict), 'documento ausente')
    obrigatorios = {
        'schema_version', 'tipo_documento', 'endereco_mac', 'data', 'resumos', 'logs',
        'lotes_atuais', 'gerado_em', 'ultima_coleta', 'classificacao_disponivel',
        'recursos_estado', 'piores_recursos', 'estado_por_categoria', 'kpis_processos',
    }
    exigir(obrigatorios <= documento.keys(), 'campos obrigatorios ausentes: ' +
           ', '.join(sorted(obrigatorios - documento.keys())))
    exigir(documento['schema_version'] == 1 and documento['tipo_documento'] == 'resumo_diario', 'schema/tipo')
    mac, dia = documento['endereco_mac'], documento['data']
    exigir(isinstance(mac, str) and re.fullmatch(r'[0-9A-F]{2}(?::[0-9A-F]{2}){5}', mac), 'MAC')
    exigir(isinstance(dia, str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}', dia), 'data')
    date.fromisoformat(dia)
    instante(documento['gerado_em'])
    if documento['ultima_coleta'] is not None:
        instante(documento['ultima_coleta'])
    exigir(type(documento['classificacao_disponivel']) is bool, 'classificacao_disponivel')
    exigir(isinstance(documento['resumos'], dict), 'resumos')
    for campo in ('inicio', 'fim', 'processos', 'containers', 'eventos', 'logs'):
        exigir(campo in documento['resumos'], 'agregacao ausente: ' + campo)
    for campo in ('logs', 'lotes_atuais', 'recursos_estado', 'piores_recursos'):
        exigir(isinstance(documento[campo], list), campo)
    referencias = documento['lotes_atuais']
    exigir(bool(referencias), 'sem fontes')
    chaves = []
    for ref in referencias:
        exigir(isinstance(ref, dict) and {'chave', 'lote_id', 'origem'} <= ref.keys(), 'referencia de lote')
        exigir(f'/maquina={mac}/data={dia}/lote={ref["lote_id"]}/capturas.json' in ref['chave'], 'identidade do lote')
        chaves.append(ref['chave'])
    exigir(len(chaves) == len(set(chaves)), 'lotes duplicados')
    ids_logs = []
    for log in documento['logs']:
        exigir(isinstance(log, dict) and {'timestamp', 'id_captura'} <= log.keys(), 'log')
        ids_logs.append(log['id_captura'])
    exigir(len(ids_logs) == len(set(ids_logs)), 'ocorrencias de log duplicadas')

    agregados_logs = documento['resumos']['logs']
    exigir(isinstance(agregados_logs, list), 'agregacoes de logs')
    exigir(sum(item.get('total', {}).get('total_observado', 0) for item in agregados_logs) == len(ids_logs),
           'contagem de logs diverge das ocorrencias')

    recursos = documento['recursos_estado']
    identidades = []
    for recurso in recursos:
        exigir(isinstance(recurso, dict) and {
            'categoria', 'metrica', 'recurso', 'unidade', 'valor_atual', 'instante', 'estado', 'limites'
        } <= recurso.keys(), 'recurso incompleto')
        exigir(recurso['estado'] in ESTADOS and numero(recurso['valor_atual']), 'estado/valor do recurso')
        instante(recurso['instante'])
        exigir(isinstance(recurso['limites'], dict), 'limites do recurso')
        if recurso['estado'] in ('atencao', 'critico'):
            instante(recurso.get('em_atencao_desde'))
        if recurso['estado'] == 'critico':
            instante(recurso.get('em_critico_desde'))
        identidades.append(json.dumps([recurso['metrica'], recurso['recurso']], sort_keys=True))
    exigir(len(identidades) == len(set(identidades)), 'recursos duplicados')
    exigir(documento['piores_recursos'] == piores_recursos(recursos), 'ranking de recursos inconsistente')
    exigir(documento['estado_por_categoria'] == estado_por_categoria(recursos), 'categorias inconsistentes')
    if not documento['classificacao_disponivel']:
        exigir(not recursos and not documento.get('evolucao'), 'classificacao sem limites')
    if 'severidade' in documento:
        exigir(documento['severidade'] in ESTADOS, 'severidade')
    evolucao = documento.get('evolucao', [])
    exigir(isinstance(evolucao, list), 'evolucao')
    for item in evolucao:
        exigir(isinstance(item, dict) and item.get('estado') in ESTADOS, 'estado da evolucao')
        instante(item.get('instante'))
    exigir([i['instante'] for i in evolucao] == sorted(set(i['instante'] for i in evolucao)), 'evolucao duplicada/desordenada')

    kpis = documento['kpis_processos']
    exigir(isinstance(kpis, dict), 'kpis_processos')
    for chave, medida in [('pico_cpu', 'cpu'), ('pico_memoria', 'memoria')]:
        kpi = kpis.get(chave)
        exigir(isinstance(kpi, dict) and {'ranking', 'destaque'} <= kpi.keys(), chave)
        ranking = kpi['ranking']
        exigir(isinstance(ranking, list) and len(ranking) <= 5, 'ranking de processos')
        exigir(kpi['destaque'] == (ranking[0] if ranking else None), 'destaque de processos')
        identidades = []
        for item in ranking:
            exigir(isinstance(item, dict) and type(item.get('pid')) is int and
                   isinstance(item.get('nome'), str) and item['nome'], 'identidade do processo')
            for campo in (f'pico_{medida}_percent', f'media_{medida}_percent'):
                exigir(numero(item.get(campo)) and item[campo] >= 0, campo)
            exigir(type(item.get('amostras_validas')) is int and item['amostras_validas'] > 0, 'amostras de processo')
            if medida == 'cpu':
                exigir(type(item.get('segundos_acima_100')) is int and
                       0 <= item['segundos_acima_100'] <= item['amostras_validas'], 'amostras acima de 100')
            else:
                for campo in ('minimo_memoria_percent', 'ultimo_memoria_percent', 'variacao_memoria_percent'):
                    exigir(numero(item.get(campo)) and item[campo] >= 0, campo)
            instante(item.get('instante_pico'))
            identidades.append((item['pid'], item['nome']))
        exigir(len(identidades) == len(set(identidades)), 'processos duplicados')
    # Também rejeita NaN/Infinity em qualquer medida aninhada.
    json.dumps(documento, allow_nan=False)
    return documento
