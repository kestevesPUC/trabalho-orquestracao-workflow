"""Indicadores técnicos e regras de alerta. Funções puras, sem I/O."""

from statistics import fmean, pstdev

CURTA, LONGA, PERIODO_RSI, PERIODO_BANDAS = 7, 21, 14, 20


def media_movel(valores, n):
    return [fmean(valores[i - n + 1 : i + 1]) if i >= n - 1 else None for i in range(len(valores))]


def rsi(valores, n=PERIODO_RSI):
    """RSI com suavização de Wilder."""
    saida = [None] * len(valores)
    if len(valores) <= n:
        return saida
    deltas = [b - a for a, b in zip(valores, valores[1:])]
    ganho = fmean(max(d, 0) for d in deltas[:n])
    perda = fmean(max(-d, 0) for d in deltas[:n])
    for i in range(n, len(valores)):
        if i > n:
            d = deltas[i - 1]
            ganho = (ganho * (n - 1) + max(d, 0)) / n
            perda = (perda * (n - 1) + max(-d, 0)) / n
        if perda == 0:
            saida[i] = 100.0 if ganho else 50.0
        else:
            saida[i] = 100 - 100 / (1 + ganho / perda)
    return saida


def bandas_bollinger(valores, n=PERIODO_BANDAS, k=2):
    superior, inferior = [None] * len(valores), [None] * len(valores)
    for i in range(n - 1, len(valores)):
        janela = valores[i - n + 1 : i + 1]
        media, desvio = fmean(janela), pstdev(janela)
        superior[i], inferior[i] = media + k * desvio, media - k * desvio
    return superior, inferior


def calcular(fechamentos):
    """Uma linha por fechamento com todos os indicadores."""
    curta, longa = media_movel(fechamentos, CURTA), media_movel(fechamentos, LONGA)
    forca = rsi(fechamentos)
    superior, inferior = bandas_bollinger(fechamentos)
    return [
        {
            "fechamento": fechamentos[i],
            "media_curta": curta[i],
            "media_longa": longa[i],
            "rsi": forca[i],
            "banda_superior": superior[i],
            "banda_inferior": inferior[i],
        }
        for i in range(len(fechamentos))
    ]


def _cruzou_acima(a0, b0, a1, b1):
    return None not in (a0, b0, a1, b1) and a0 <= b0 and a1 > b1


def alertas(anterior, atual):
    """Alertas disparam só no CRUZAMENTO do limite, para não repetir a cada candle."""
    a, b = anterior, atual
    regras = {
        "rsi_sobrecompra": (_cruzou_acima(a["rsi"], 70, b["rsi"], 70), b["rsi"]),
        "rsi_sobrevenda": (_cruzou_acima(30, a["rsi"], 30, b["rsi"]), b["rsi"]),
        "rompeu_banda_superior": (
            _cruzou_acima(a["fechamento"], a["banda_superior"], b["fechamento"], b["banda_superior"]),
            b["fechamento"],
        ),
        "rompeu_banda_inferior": (
            _cruzou_acima(a["banda_inferior"], a["fechamento"], b["banda_inferior"], b["fechamento"]),
            b["fechamento"],
        ),
        "cruzamento_de_alta": (
            _cruzou_acima(a["media_curta"], a["media_longa"], b["media_curta"], b["media_longa"]),
            b["fechamento"],
        ),
        "cruzamento_de_baixa": (
            _cruzou_acima(a["media_longa"], a["media_curta"], b["media_longa"], b["media_curta"]),
            b["fechamento"],
        ),
    }
    return [(regra, valor) for regra, (disparou, valor) in regras.items() if disparou]
