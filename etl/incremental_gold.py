"""Índice v2 e checkpoints diários. Nenhum objeto é excluído do S3."""
import json
import re
import time
import uuid
from datetime import date, datetime, timezone

from botocore.exceptions import ClientError
from etl.contrato_gold import VERSAO_CONTRATO, validar_resumo

INDICE = 'controle/gold/indice-v2.json'
BLOQUEIO = 'controle/gold/bloqueio.json'
BLOQUEIO_ANTIGO = 'controle/gold/execucao.lock'
from etl.operacao_etl import (contexto_lambda, gravacoes_permitidas, verificar_recursos,
                          registrar_log, TempoInsuficiente)
from etl.historico_gold import planejar_reconciliacao
TempoEsgotando = TempoInsuficiente


def ler_json(gold, chave):
    try:
        resposta = gold.s3.get_object(Bucket=gold.BUCKET, Key=chave)
    except ClientError as erro:
        if erro.response['Error']['Code'] in ('NoSuchKey', '404', 'NotFound'):
            return None, None
        raise
    with resposta['Body'] as corpo:
        return json.loads(corpo.read()), resposta['ETag']


def gravar_json(gold, chave, valor, etag=None):
    condicao = {'IfMatch': etag} if etag else {'IfNoneMatch': '*'}
    resposta = gold.s3.put_object(
        Bucket=gold.BUCKET, Key=chave,
        Body=json.dumps(valor, ensure_ascii=False, allow_nan=False).encode(),
        ContentType='application/json', **condicao)
    return resposta['ETag']


def tipo_arquivo(gold, chave):
    for pasta in ('docker/metricas', 'docker/eventos', 'docker/logs', 'metricas', 'processos'):
        if chave.startswith(gold.SILVER + pasta + '/') and chave.lower().endswith('.csv'):
            return pasta.replace('/', '_')
    return None


def listar_fontes(gold):
    return {item['Key']: item for pagina in gold.s3.get_paginator('list_objects_v2').paginate(
        Bucket=gold.BUCKET, Prefix=gold.SILVER) for item in pagina.get('Contents', [])
        if tipo_arquivo(gold, item['Key'])}


def validar_opcoes(dias_por_execucao, datas, solicitacao_id, exigir, simular):
    if type(dias_por_execucao) is not int or dias_por_execucao < 1:
        raise ValueError('dias_por_execucao deve ser um inteiro positivo')
    if type(exigir) is not bool or type(simular) is not bool:
        raise ValueError('exigir_classificacao e simular devem ser booleanos')
    if datas is None:
        if solicitacao_id is not None:
            raise ValueError('solicitacao_id exige reprocessar_datas')
        return None
    if not isinstance(datas, list) or not datas:
        raise ValueError('reprocessar_datas deve ser uma lista nao vazia')
    for dia in datas:
        if not isinstance(dia, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', dia):
            raise ValueError('Data deve estar no formato YYYY-MM-DD')
        date.fromisoformat(dia)
    if not isinstance(solicitacao_id, str) or not re.fullmatch(r'[A-Za-z0-9_.-]{1,100}', solicitacao_id):
        raise ValueError('Informe solicitacao_id estavel para retomar sem duplicar o reprocessamento')
    return sorted(set(datas))


def executar_incremental(gold, dias_por_execucao=1, reprocessar_datas=None,
                         solicitacao_id=None, exigir_classificacao=True, simular=False, reconciliar_indice=False):
    datas = validar_opcoes(dias_por_execucao, reprocessar_datas, solicitacao_id,
                           exigir_classificacao, simular)
    if type(reconciliar_indice) is not bool or (reconciliar_indice and datas is not None):
        raise ValueError("Reconciliacao e reprocessamento sao operacoes distintas")
    contexto = contexto_lambda.get()
    inicio = time.time()
    duracao = contexto.get_remaining_time_in_millis() / 1000 if contexto else 900
    expira = inicio + duracao + 60
    locks = {}

    def verificar():
        verificar_recursos()
        if time.time() >= expira:
            raise TempoEsgotando('Prazo de execução encerrado')
        for chave, etag in locks.items():
            _, atual = ler_json(gold, chave)
            if atual != etag:
                raise RuntimeError('Bloqueio perdido durante o processamento')

    def liberar():
        falha = None
        for chave, etag in reversed(list(locks.items())):
            try:
                gravar_json(gold, chave, {'expira_em': 0, 'liberado': True}, etag)
            except Exception as erro:
                falha = erro
        locks.clear()
        if falha:
            raise falha

    if not simular:
        try:
            # Ordem fixa: coordena tanto com execucao.lock quanto com bloqueio.json.
            for chave in (BLOQUEIO_ANTIGO, BLOQUEIO):
                try:
                    anterior, etag = ler_json(gold, chave)
                except ValueError as erro:
                    raise RuntimeError('Bloqueio legado sem prazo: verifique o proprietario antes de liberar') from erro
                if anterior is not None:
                    if not isinstance(anterior, dict) or type(anterior.get('expira_em')) not in (int, float):
                        raise RuntimeError('Bloqueio sem prazo valido: exige verificacao manual')
                    if anterior['expira_em'] > time.time():
                        raise RuntimeError('Outra execução Gold está em andamento')
                locks[chave] = gravar_json(gold, chave, {
                    'proprietario': getattr(contexto, 'aws_request_id', None) or str(uuid.uuid4()),
                    'expira_em': expira,
                }, etag)
        except Exception:
            liberar()
            raise

    concluidos_agora = []
    try:
        verificar()
        indice, etag_indice = ler_json(gold, INDICE)
        if indice is None:
            indice = {'arquivos': {}, 'concluidos': {}}
        if not isinstance(indice.get('arquivos'), dict) or not isinstance(indice.get('concluidos'), dict):
            raise ValueError('Indice v2 invalido; preserve o objeto e investigue antes de recuperar')
        if reconciliar_indice:
            plano = planejar_reconciliacao(gold, indice)
            if not simular:
                if plano['erros']:
                    raise ValueError('Reconciliacao invalida: ' + json.dumps(plano['erros'], ensure_ascii=False))
                verificar()
                gravar_json(gold, INDICE, indice, etag_indice)
                plano['simulacao'] = False
            return plano
        protecao = indice.get('historico_protegido', {})
        pares_protegidos = {(p['endereco_mac'], p['data']) for k, p in protecao.items()
                            if '/hora=' not in k}
        checkpoints_anteriores = dict(indice['concluidos'])
        tentativas_anteriores = dict(indice.get('em_andamento', {}))
        fontes = listar_fontes(gold)
        ausentes = set(indice['arquivos']) - set(fontes)
        if ausentes:
            raise ValueError('Fontes indexadas ausentes na Silver; recuperacao interrompida')
        afetados = set()
        fontes_alteradas = set()
        for chave, arquivo in sorted(fontes.items()):
            verificar()
            anterior = indice['arquivos'].get(chave)
            if anterior and anterior.get('etag') == arquivo['ETag']:
                continue
            fontes_alteradas.add(chave)
            df, tipo, _ = gold.ler_arquivo(chave, tipo_arquivo(gold, chave))
            horarios = df['TIMESTAMP']
            if tipo.startswith('docker_'):
                horarios = horarios.dt.tz_convert(gold.FUSO_DIA)
            pares = sorted(set(zip(df['ENDERECO_MAC'], horarios.dt.strftime('%Y-%m-%d'))))
            afetados.update(d for _, d in pares)
            afetados.update(d for _, d in (anterior or {}).get('dias', []))
            indice['arquivos'][chave] = {'etag': arquivo['ETag'], 'dias': [list(p) for p in pares]}
        todos_dias = sorted({d for arquivo in indice['arquivos'].values() for _, d in arquivo['dias']})
        for dia, concluido in list(indice['concluidos'].items()):
            if not concluido.get('objetos') or any(not gold.arquivo_existe(k) for k in concluido['objetos']):
                afetados.add(dia)
        for dia in afetados:
            if indice['concluidos'].get(dia, {}).get('origem') != 'historico_restaurado':
                indice['concluidos'].pop(dia, None)
            indice.setdefault('em_andamento', {}).pop(dia, None)

        permitidas, externos = {}, set()
        pares = {(mac, dia) for a in indice['arquivos'].values() for mac, dia in a['dias']}
        for mac, dia in sorted(pares):
            if (mac, dia) in pares_protegidos:
                continue
            chave = f'{gold.GOLD}resumos/maquina={mac}/data={dia}/resumo.json'
            if not gold.arquivo_existe(chave):
                continue
            doc, etag = ler_json(gold, chave)
            tentativa = tentativas_anteriores.get(dia)
            propria = (indice.get('resumos_gerados', {}).get(chave) == etag or
                       (tentativa is not None and doc.get('gerado_em') == tentativa))
            if not propria and datas is not None and dia in datas:
                # Recuperação explícita de resumos legados incompletos. Originais
                # válidos e qualquer documento enriquecido continuam protegidos.
                try:
                    validar_resumo(doc)
                except ValueError:
                    propria = (doc.get('endereco_mac') == mac and doc.get('data') == dia and
                               doc.get('tipo_documento') == 'resumo_diario' and
                               not any(c in doc for c in ('prototipo_docker', 'series_minuto', 'granularidade')))
            if propria:
                permitidas[chave] = etag
            else:
                pares_protegidos.add((mac, dia))
                externos.add((mac, dia))
                # O checkpoint anterior não prova a validade de uma restauração externa.
                indice['concluidos'].pop(dia, None)
                registrar_log('historico_externo_preservado', chave=chave)

        for chave in fontes_alteradas:
            bloqueados = [p for p in indice['arquivos'][chave]['dias'] if tuple(p) in pares_protegidos]
            if bloqueados:
                indice.setdefault('fontes_protegidas_pendentes', {})[chave] = {
                    'etag': fontes[chave]['ETag'], 'pares': bloqueados,
                    'motivo': 'Capturas preservadas na Silver; nao incorporadas ao historico imutavel'}
        pedido = None
        if datas is not None:
            if set(datas) - set(todos_dias):
                raise ValueError('Data solicitada sem fontes na Silver')
            pedidos = indice.setdefault('reprocessamentos', {})
            pedido = pedidos.get(solicitacao_id)
            if pedido is not None:
                if pedido['datas'] != datas or pedido['exigir_classificacao'] != exigir_classificacao:
                    raise ValueError('solicitacao_id ja utilizado com outros parametros')
            else:
                pedido = {'datas': datas, 'exigir_classificacao': exigir_classificacao, 'concluidas': []}
                pedidos[solicitacao_id] = pedido
                for dia in datas:
                    if any(d == dia and (mac, d) not in pares_protegidos for mac, d in pares):
                        indice['concluidos'].pop(dia, None)
                    indice.setdefault('em_andamento', {}).pop(dia, None)

        # Pedidos ficam persistidos, inclusive se a próxima invocação for agendada.
        pedidos = indice.get('reprocessamentos', {})
        pendencias_pedidos = {dia for p in pedidos.values() for dia in p['datas'] if dia not in p['concluidas']}
        pendentes = sorted((set(todos_dias) - set(indice['concluidos'])) | pendencias_pedidos | afetados)
        if datas is not None:
            pendentes = [d for d in pendentes if d in datas]
        dias_bloqueados = sorted(d for d in pendentes if all((mac, d) in pares_protegidos
                                  for mac, data in pares if data == d))
        pendentes = [d for d in pendentes if d not in dias_bloqueados]
        protecao_resultado = {'fontes_protegidas_pendentes': sorted(indice.get('fontes_protegidas_pendentes', {})),
                             'dias_protegidos': sorted({d for _, d in pares_protegidos}),
                             'reconciliacao_necessaria': [list(p) for p in sorted(externos)],
                             'reprocessamentos_bloqueados': dias_bloqueados if datas is not None else []}
        if simular:
            return {'simulacao': True, **protecao_resultado, 'datas_planejadas': pendentes,
                    'dias_concluidos': [], 'pendente': bool(pendentes),
                    'arquivos': sorted(k for k, a in indice['arquivos'].items()
                                       if any(d in pendentes for _, d in a['dias']))}

        # Persiste descoberta/invalidação antes de publicar; nunca conclui antecipadamente.
        etag_indice = gravar_json(gold, INDICE, indice, etag_indice)
        for dia in pendentes[:dias_por_execucao]:
            verificar()
            gerado_em = indice.setdefault('em_andamento', {}).setdefault(
                dia, datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'))
            etag_indice = gravar_json(gold, INDICE, indice, etag_indice)
            selecionados = [fontes[k] for k, a in sorted(indice['arquivos'].items())
                            if any(d == dia and (mac, d) not in pares_protegidos for mac, d in a['dias'])]
            exigir = any(p['exigir_classificacao'] and dia in p['datas'] and dia not in p['concluidas']
                         for p in pedidos.values())
            token_permissao = gravacoes_permitidas.set(permitidas)
            try:
                resultado = gold.processar_gold_completo(selecionados, {dia}, gerado_em, exigir, verificar, pares_protegidos)
            finally:
                gravacoes_permitidas.reset(token_permissao)
            verificar()
            # O conteúdo efetivamente publicado também é validado antes do checkpoint.
            resumos = []
            etags_gerados = {}
            for chave in resultado['objetos']:
                if '/resumos/' in chave:
                    documento, etag_doc = ler_json(gold, chave)
                    etags_gerados[chave] = etag_doc
                    validar_resumo(documento)
                    resumos.append((documento['endereco_mac'], documento['data']))
                    for ref in documento['lotes_atuais']:
                        if not gold.arquivo_existe(ref['chave']):
                            raise ValueError('Lote referenciado nao foi publicado')
                elif not gold.arquivo_existe(chave):
                    raise ValueError('Publicacao incompleta')
            esperados = {(mac, d) for a in indice['arquivos'].values() for mac, d in a['dias'] if d == dia and (mac, d) not in pares_protegidos}
            if set(resumos) != esperados:
                raise ValueError('Faltam resumos de maquinas no checkpoint diario')
            for fonte in selecionados:
                atual = gold.s3.head_object(Bucket=gold.BUCKET, Key=fonte['Key'])
                if atual['ETag'] != fonte['ETag']:
                    raise ValueError('Fonte alterada durante processamento; tente novamente')
            verificar()
            indice.setdefault('resumos_gerados', {}).update(etags_gerados)
            preservados = checkpoints_anteriores.get(dia, {}).get('objetos', []) if any(d == dia for _, d in pares_protegidos) else []
            if not any(d == dia for _, d in externos):
                indice['concluidos'][dia] = {'objetos': sorted(set(resultado['objetos']) | set(preservados)),
                                            'contrato_resumo': VERSAO_CONTRATO}
            indice['em_andamento'].pop(dia, None)
            for p in pedidos.values():
                if dia in p['datas'] and dia not in p['concluidas']:
                    p['concluidas'].append(dia)
                    p['concluidas'].sort()
            etag_indice = gravar_json(gold, INDICE, indice, etag_indice)
            concluidos_agora.append(dia)
        return {'dias_concluidos': concluidos_agora, **protecao_resultado,
                'pendente': bool(set(pendentes) - set(concluidos_agora))}
    except TempoEsgotando:
        return {'dias_concluidos': concluidos_agora, 'pendente': True}
    finally:
        liberar()
