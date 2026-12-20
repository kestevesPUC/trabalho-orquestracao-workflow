"""Regras de qualidade aplicadas entre Bronze e Silver."""

from decimal import Decimal, InvalidOperation


def validar(payload):
    """Recebe o candle bruto e devolve (dados_tipados, None) ou (None, motivo)."""
    try:
        abertura, maxima, minima, fechamento, volume = (Decimal(str(v)) for v in payload[1:6])
    except (InvalidOperation, ValueError, TypeError):
        return None, "campo ausente ou não numérico"

    numeros = (abertura, maxima, minima, fechamento, volume)
    if not all(n.is_finite() for n in numeros):
        return None, "valor não finito"
    if min(abertura, maxima, minima, fechamento) <= 0:
        return None, "preço menor ou igual a zero"
    if volume < 0:
        return None, "volume negativo"
    if maxima < max(abertura, fechamento) or minima > min(abertura, fechamento):
        return None, "máxima/mínima incoerentes"
    return numeros, None
