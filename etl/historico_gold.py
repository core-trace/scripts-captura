"""Reconcilia a Gold restaurada sem reescrever seus documentos ou fabricar fontes."""
import hashlib
import json
import re
from datetime import date

from etl.contrato_gold import validar_resumo, exigir, VERSAO_CONTRATO
from etl.operacao_etl import verificar_recursos, registrar_log


def ler_documento(gold, chave):
    verificar_recursos()
    resposta = gold.s3.get_object(Bucket=gold.BUCKET, Key=chave)
    with resposta['Body'] as corpo:
        conteudo = corpo.read()
    return json.loads(conteudo), {'etag': resposta['ETag'], 'sha256': hashlib.sha256(conteudo).hexdigest()}


def identidade_chave(gold, chave):
    padrao = re.escape(gold.GOLD) + r'resumos/maquina=([0-9A-F]{2}(?::[0-9A-F]{2}){5})/data=(\d{4}-\d{2}-\d{2})/(?:hora=\d{4}/)?resumo.json'
    match = re.fullmatch(padrao, chave)
    exigir(match is not None, 'caminho do resumo historico')
    mac, dia = match.groups()
    date.fromisoformat(dia)
    return mac, dia


def validar_historico(gold, chave, doc):
    mac, dia = identidade_chave(gold, chave)
    exigir(isinstance(doc, dict) and doc.get('endereco_mac') == mac and doc.get('data') == dia,
           'identidade historica diverge do caminho')
    exigir(doc.get('schema_version') == 1 and doc.get('tipo_documento') == 'resumo_diario', 'tipo historico')
    if '/hora=' not in chave:
        validar_resumo(doc)
    else:
        # Documentos horários Docker têm outro contrato. A proteção usa identidade
        # e manifesto, não depende dos marcadores de protótipo do cenário.
        resumo = doc.get('resumos')
        exigir(isinstance(resumo, dict), 'agregacoes Docker ausentes')
        for campo in ('containers', 'eventos', 'logs'):
            exigir(isinstance(resumo.get(campo), list), 'agregacao Docker: ' + campo)
        exigir(isinstance(doc.get('logs'), list), 'logs Docker ausentes')
        for container in resumo['containers']:
            exigir(isinstance(container, dict) and container.get('container_id') and container.get('nome'),
                   'identidade de container ausente')
        json.dumps(doc, allow_nan=False)
    return mac, dia


def planejar_reconciliacao(gold, indice):
    objetos = {}
    for pagina in gold.s3.get_paginator('list_objects_v2').paginate(Bucket=gold.BUCKET, Prefix=gold.GOLD+'resumos/'):
        verificar_recursos()
        objetos.update({o['Key']: o for o in pagina.get('Contents', []) if o['Key'].endswith('/resumo.json')})
    protegidos, documentos_dia, pares_dia, erros, lotes = {}, {}, {}, [], {}
    for chave in sorted(objetos):
        try:
            doc, prova = ler_documento(gold, chave)
            mac, dia = validar_historico(gold, chave, doc)
            prova.update(endereco_mac=mac, data=dia)
            protegidos[chave] = prova
            documentos_dia.setdefault(dia, set()).add(chave)
            if '/hora=' in chave:
                continue
            pares_dia.setdefault(dia, set()).add((mac, dia))
            for ref in doc['lotes_atuais']:
                destino = f"{gold.GOLD}lotes/maquina={mac}/data={dia}/lote={ref['lote_id']}/capturas.json"
                exigir(ref['chave'] == destino, 'referencia fora da identidade/prefixo esperado')
                if destino not in lotes:
                    lote, prova_lote = ler_documento(gold, destino)
                    exigir(lote.get('tipo_documento') == 'lote' and lote.get('schema_version') == 1,
                           'tipo do lote historico')
                    exigir(lote.get('endereco_mac') == mac and lote.get('data') == dia and
                           lote.get('lote_id') == ref['lote_id'] and lote.get('origem') == ref['origem'],
                           'identidade/origem do lote historico')
                    for campo in ('metricas', 'processos', 'containers', 'eventos', 'logs'):
                        exigir(isinstance(lote.get(campo), list), 'colecao ausente no lote: ' + campo)
                    lotes[destino] = prova_lote
                documentos_dia[dia].add(destino)
        except (ValueError, KeyError, TypeError) as erro:
            erros.append({'chave': chave, 'erro': str(erro)})
        except gold.ClientError as erro:
            if erro.response['Error']['Code'] not in ('404', 'NoSuchKey', 'NotFound'):
                raise
            erros.append({'chave': chave, 'erro': 'Lote referenciado ausente'})
    esperados = {}
    for arquivo in indice['arquivos'].values():
        for mac, dia in arquivo['dias']:
            esperados.setdefault(dia, set()).add((mac, dia))
    dias_validos = []
    for dia, pares in pares_dia.items():
        if esperados.get(dia, set()) - pares:
            erros.append({'data': dia, 'erro': 'Faltam resumos diarios de maquinas indexadas'})
        else:
            dias_validos.append(dia)
    invalidar = []
    for dia, checkpoint in indice['concluidos'].items():
        verificar_recursos()
        if dia not in dias_validos and any(not gold.arquivo_existe(k) for k in checkpoint.get('objetos', [])):
            invalidar.append(dia)
    # ETags confirmados no fim: uma restauração concorrente não vira checkpoint.
    for chave, prova in {**protegidos, **lotes}.items():
        verificar_recursos()
        if gold.s3.head_object(Bucket=gold.BUCKET, Key=chave)['ETag'] != prova['etag']:
            erros.append({'chave': chave, 'erro': 'Objeto alterado durante reconciliacao'})
    plano = {'simulacao': True, 'dias_reconciliados': sorted(dias_validos),
             'checkpoints_invalidos': sorted(invalidar), 'resumos_protegidos': len(protegidos),
             'lotes_validados': len(lotes), 'erros': erros, 'pendente': bool(erros), 'dias_concluidos': []}
    if erros:
        return plano
    for dia in invalidar:
        indice['concluidos'].pop(dia, None)
    indice.setdefault('historico_protegido', {}).update(protegidos)
    for dia in dias_validos:
        indice['concluidos'][dia] = {'objetos': sorted(documentos_dia[dia]),
                                    'contrato_resumo': VERSAO_CONTRATO, 'origem': 'historico_restaurado'}
        indice.setdefault('em_andamento', {}).pop(dia, None)
        for pedido in indice.get('reprocessamentos', {}).values():
            if dia in pedido['datas'] and dia not in pedido['concluidas']:
                pedido['concluidas'].append(dia)
    registrar_log('reconciliacao_validada', resumos=len(protegidos), lotes=len(lotes), dias=len(dias_validos))
    return plano
