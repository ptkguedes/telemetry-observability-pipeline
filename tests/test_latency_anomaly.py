"""
Testes do detector de anomalia de latencia (`app/latency_anomaly.py`).

A janela e um `collections.deque(maxlen=N)`. Estes testes cobrem o contrato
que importa numa entrevista: aquecimento, descarte do mais antigo, valor
normal contra valor anomalo, e configuracao de N e k.
"""

from __future__ import annotations

import math
from collections import deque

import pytest

from app.latency_anomaly import (
    ENV_K,
    ENV_MIN_SAMPLES,
    ENV_WINDOW_SIZE,
    LatencyAlertConfig,
    LatencyAnomalyDetector,
)
from app.producer import _parse_args


def _config(window_size: int, k: float, min_samples: int | None = None) -> LatencyAlertConfig:
    return LatencyAlertConfig(window_size=window_size, k=k, min_samples=min_samples)


# ---------------------------------------------------------------------------
# Aquecimento
# ---------------------------------------------------------------------------
def test_aquecimento_nao_alerta_mesmo_com_pico() -> None:
    """Com menos de `min_samples` na janela, nenhum valor e anomalia."""
    detector = LatencyAnomalyDetector(_config(window_size=5, k=1.0, min_samples=3))

    decisoes = [detector.observe(valor) for valor in (10.0, 10.0, 10_000.0)]

    assert [decisao.anomalous for decisao in decisoes] == [False, False, False]
    assert [decisao.warmed_up for decisao in decisoes] == [False, False, False]
    assert [decisao.threshold_ms for decisao in decisoes] == [None, None, None]
    assert detector.window == (10.0, 10.0, 10_000.0)

    # A amostra seguinte ja e julgada contra as tres anteriores.
    seguinte = detector.observe(10.0)
    assert seguinte.warmed_up is True
    assert seguinte.baseline_count == 3


# ---------------------------------------------------------------------------
# Normal x anomalo, e a ordem avaliar-depois-inserir
# ---------------------------------------------------------------------------
def test_valor_normal_nao_alerta_e_pico_alerta() -> None:
    """Acima de media + k * desvio e anomalia; a propria amostra nao entra na media."""
    detector = LatencyAnomalyDetector(_config(window_size=8, k=3.0, min_samples=4))

    for _ in range(4):
        aquecimento = detector.observe(100.0)
        assert aquecimento.anomalous is False
        assert aquecimento.warmed_up is False

    estavel = detector.observe(100.0)
    assert estavel.warmed_up is True
    assert estavel.anomalous is False
    assert estavel.baseline_count == 4
    assert estavel.mean_ms == pytest.approx(100.0)
    assert estavel.stddev_ms == pytest.approx(0.0)
    assert estavel.threshold_ms == pytest.approx(100.0)
    assert estavel.z_score == pytest.approx(0.0)

    pico = detector.observe(250.0)
    assert pico.anomalous is True
    # Media das cinco observacoes de 100, sem o 250.
    assert pico.mean_ms == pytest.approx(100.0)
    assert pico.threshold_ms == pytest.approx(100.0)
    assert pico.baseline_count == 5
    assert pico.z_score == math.inf
    assert detector.window[-1] == pytest.approx(250.0)


def test_latencia_abaixo_da_media_nao_alerta() -> None:
    """O limiar e so a cauda lenta: ficar abaixo da media nao e anomalia."""
    detector = LatencyAnomalyDetector(_config(window_size=8, k=3.0, min_samples=4))
    for _ in range(4):
        detector.observe(100.0)

    rapido = detector.observe(1.0)

    assert rapido.warmed_up is True
    assert rapido.anomalous is False
    assert rapido.z_score == -math.inf


# ---------------------------------------------------------------------------
# Evicao (maxlen)
# ---------------------------------------------------------------------------
def test_deque_maxlen_descarta_o_mais_antigo() -> None:
    """A janela nunca passa de N e o elemento mais antigo sai primeiro."""
    n = 4
    detector = LatencyAnomalyDetector(_config(window_size=n, k=3.0, min_samples=2))

    for valor in range(1, 11):
        detector.observe(float(valor))

    # O contrato estrutural: deque de capacidade fixa, nao uma lista fatiada.
    assert isinstance(detector._samples, deque)
    assert detector._samples.maxlen == n
    assert len(detector.window) == n
    assert detector.window == (7.0, 8.0, 9.0, 10.0)


def test_depois_da_evicao_o_novo_patamar_deixa_de_ser_anomalia() -> None:
    """Quando os valores antigos saem da janela, o patamar novo vira a media."""
    detector = LatencyAnomalyDetector(_config(window_size=4, k=1.0, min_samples=4))
    serie = [10.0, 10.0, 10.0, 10.0, 50.0, 50.0, 50.0, 50.0, 50.0]

    flags = [detector.observe(valor).anomalous for valor in serie]

    # Quatro 10s de aquecimento, depois os dois primeiros 50s ainda enxergam
    # os 10s e disparam. Com a janela tomada por 50s, 50 deixa de ser anomalia.
    assert flags == [False, False, False, False, True, True, False, False, False]
    assert detector.window == (50.0, 50.0, 50.0, 50.0)


# ---------------------------------------------------------------------------
# Configuracao (N, k, aquecimento, ambiente, CLI)
# ---------------------------------------------------------------------------
def test_k_maior_exige_desvio_maior() -> None:
    """O mesmo 21ms cabe em k=3 e estoura em k=1, com a mesma janela de base."""
    # Janela [10, 20, 10, 20]: media 15, desvio populacional 5.
    # k=1 -> limiar 20; k=3 -> limiar 30.
    base = (10.0, 20.0, 10.0, 20.0)
    sensivel = LatencyAnomalyDetector(_config(window_size=6, k=1.0, min_samples=4))
    folgado = LatencyAnomalyDetector(_config(window_size=6, k=3.0, min_samples=4))

    for valor in base:
        assert sensivel.observe(valor).anomalous is False
        assert folgado.observe(valor).anomalous is False

    baixa = sensivel.observe(21.0)
    alta = folgado.observe(21.0)
    assert baixa.anomalous is True
    assert alta.anomalous is False
    assert baixa.mean_ms == pytest.approx(15.0)
    assert baixa.stddev_ms == pytest.approx(5.0)
    assert baixa.threshold_ms == pytest.approx(20.0)
    assert alta.threshold_ms == pytest.approx(30.0)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"window_size": 1, "k": 3.0, "min_samples": 1},
        {"window_size": 4, "k": -0.1, "min_samples": 2},
        {"window_size": 4, "k": math.nan, "min_samples": 2},
        {"window_size": 4, "k": 3.0, "min_samples": 1},
        {"window_size": 4, "k": 3.0, "min_samples": 5},
        {"window_size": True, "k": 3.0, "min_samples": 2},
    ],
)
def test_config_rejeita_parametros_invalidos(kwargs: dict[str, object]) -> None:
    """N, k e o aquecimento fora do contrato levantam ValueError."""
    with pytest.raises(ValueError):
        LatencyAlertConfig(**kwargs)  # type: ignore[arg-type]


def test_aquecimento_omitido_acompanha_o_tamanho_da_janela() -> None:
    """Sem `min_samples`, o alerta so comeca com o deque cheio."""
    config = LatencyAlertConfig(window_size=5, k=2)
    assert config.window_size == 5
    assert config.k == pytest.approx(2.0)
    assert config.min_samples == 5


def test_config_le_variaveis_de_ambiente() -> None:
    """N, k e o aquecimento saem do ambiente quando ele esta preenchido."""
    config = LatencyAlertConfig.from_env(
        {
            ENV_WINDOW_SIZE: "12",
            ENV_K: "2.5",
            ENV_MIN_SAMPLES: "6",
        }
    )
    assert config == LatencyAlertConfig(window_size=12, k=2.5, min_samples=6)


def test_config_ambiente_em_branco_usa_o_padrao() -> None:
    """Variavel ausente ou vazia nao quebra o padrao (N=20, k=3, aquecimento=N)."""
    config = LatencyAlertConfig.from_env({ENV_WINDOW_SIZE: "  ", ENV_K: ""})
    assert config.window_size == 20
    assert config.k == pytest.approx(3.0)
    assert config.min_samples == 20


def test_config_ambiente_invalido_levanta_value_error() -> None:
    """Texto no lugar de numero vira ValueError com o nome da variavel."""
    with pytest.raises(ValueError, match=ENV_WINDOW_SIZE):
        LatencyAlertConfig.from_env({ENV_WINDOW_SIZE: "nope"})


def test_resolve_encolhe_o_aquecimento_quando_so_n_diminui() -> None:
    """Um N explicito menor que o aquecimento do ambiente cabe na janela."""
    config = LatencyAlertConfig.resolve(
        window_size=8,
        environ={
            ENV_WINDOW_SIZE: "30",
            ENV_K: "2",
            ENV_MIN_SAMPLES: "20",
        },
    )
    assert config.window_size == 8
    assert config.k == pytest.approx(2.0)
    assert config.min_samples == 8


def test_cli_aplica_n_e_k() -> None:
    """As flags do producer alimentam o mesmo config do detector."""
    args = _parse_args(["--latency-window", "8", "--latency-k", "2.5", "--latency-min-samples", "4"])
    assert args.alert_config == LatencyAlertConfig(window_size=8, k=2.5, min_samples=4)


def test_cli_rejeita_janela_invalida() -> None:
    """N < 2 encerra o parser com erro, em vez de subir um detector quebrado."""
    with pytest.raises(SystemExit):
        _parse_args(["--latency-window", "1"])


# ---------------------------------------------------------------------------
# Entrada invalida
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("valor", [-1.0, float("nan"), float("inf"), "80", None, True])
def test_latencia_invalida_nao_entra_na_janela(valor: object) -> None:
    """Valor rejeitado nao move a janela."""
    detector = LatencyAnomalyDetector(_config(window_size=4, k=3.0, min_samples=2))
    detector.observe(10.0)

    with pytest.raises(ValueError):
        detector.observe(valor)  # type: ignore[arg-type]

    assert detector.window == (10.0,)
