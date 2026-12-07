"""
Detector de anomalia de latencia por janela deslizante.

Componente reutilizavel, sem I/O: o producer avalia cada evento ao vivo e o
dashboard reexecuta a mesma regra sobre a serie carregada. A janela guarda as
ultimas N latencias em um `collections.deque(maxlen=N)`.

Por que um deque com maxlen:
    * `append` no fim e O(1).
    * Quando a janela ja tem N itens, o `maxlen` descarta o mais antigo tambem
      em O(1), sem deslocar o restante e sem realocar.
    * Essa e a estrutura classica de janela deslizante de tamanho fixo: uma fila
      de capacidade limitada.

A regra de alerta e `latencia > media + k * desvio` da janela atual. A amostra
nova e julgada *antes* de entrar na janela, para que o proprio pico nao eleve
o limiar que o julga. Enquanto houver menos de `min_samples` observacoes
(aquecimento), o detector apenas acumula e nao alerta: desvio com poucas
amostras nao e um sinal.

Media e desvio sao recalculados sobre os N pontos (O(N) por amostra). O deque
nao torna esse calculo O(1); ele torna O(1) a entrada da amostra nova e a
saida da mais antiga. Para uma janela curta de latencias isso e o bastante e
fica legivel.
"""

from __future__ import annotations

import math
import os
import statistics
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass

# Padroes pensados para o producer (1 evento a cada ~2s): 20 amostras cobrem
# cerca de 40s de trafego recente, e k=3 e o limiar classico de tres sigmas.
DEFAULT_WINDOW_SIZE: int = 20
DEFAULT_K: float = 3.0

ENV_WINDOW_SIZE: str = "TELEMETRY_LATENCY_WINDOW_SIZE"
ENV_K: str = "TELEMETRY_LATENCY_K"
ENV_MIN_SAMPLES: str = "TELEMETRY_LATENCY_MIN_SAMPLES"


@dataclass(frozen=True, slots=True)
class LatencyAlertConfig:
    """Parametros do detector. N e k (e o aquecimento) sao configuraveis.

    `min_samples` omitido (`None`) acompanha `window_size`: o alerta so
    comeca com a janela cheia. `min_samples` nao pode passar de N, porque o
    deque nunca guarda mais do que `maxlen` elementos.

    Attributes:
        window_size: capacidade N da janela (`deque(maxlen=N)`).
        k: multiplicador do desvio padrao no limiar `media + k * desvio`.
        min_samples: observacoes exigidas antes do primeiro alerta.
    """

    window_size: int = DEFAULT_WINDOW_SIZE
    k: float = DEFAULT_K
    min_samples: int | None = None

    def __post_init__(self) -> None:
        window_size = _require_int("window_size", self.window_size)
        if window_size < 2:
            raise ValueError("window_size (N) deve ser >= 2.")

        if isinstance(self.k, bool) or not isinstance(self.k, (int, float)):
            raise ValueError("k deve ser um numero finito >= 0.")
        k = float(self.k)
        if not math.isfinite(k) or k < 0:
            raise ValueError("k deve ser um numero finito >= 0.")

        if self.min_samples is None:
            min_samples = window_size
        else:
            min_samples = _require_int("min_samples", self.min_samples)
        if min_samples < 2:
            raise ValueError("min_samples deve ser >= 2.")
        if min_samples > window_size:
            raise ValueError(
                "min_samples nao pode exceder window_size: "
                "o deque descarta o que passar de N."
            )

        # frozen + slots: o ajuste do aquecimento padrao passa por setattr.
        object.__setattr__(self, "window_size", window_size)
        object.__setattr__(self, "k", k)
        object.__setattr__(self, "min_samples", min_samples)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> LatencyAlertConfig:
        """Le N, k e o aquecimento das variaveis de ambiente.

        Args:
            environ: mapeamento a consultar. Quando `None`, usa `os.environ`.
                Um mapeamento explicito facilita o teste sem alterar o processo.

        Variavel ausente ou em branco cai no padrao. `TELEMETRY_LATENCY_MIN_SAMPLES`
        ausente faz o aquecimento acompanhar N.
        """
        env = os.environ if environ is None else environ
        window_size = _read_int(env, ENV_WINDOW_SIZE, DEFAULT_WINDOW_SIZE)
        k = _read_float(env, ENV_K, DEFAULT_K)
        if _is_blank(env.get(ENV_MIN_SAMPLES)):
            min_samples: int | None = None
        else:
            min_samples = _read_int(env, ENV_MIN_SAMPLES, window_size)
        return cls(window_size=window_size, k=k, min_samples=min_samples)

    @classmethod
    def resolve(
        cls,
        window_size: int | None = None,
        k: float | None = None,
        min_samples: int | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> LatencyAlertConfig:
        """Combina overrides explicitos (CLI) com o que veio do ambiente.

        Um N explicito sem aquecimento explicito encolhe `min_samples` para
        caber na janela nova (`min(aquecimento_atual, N)`).
        """
        base = cls.from_env(environ)
        resolved_window = base.window_size if window_size is None else window_size
        resolved_k = base.k if k is None else k
        base_warm = base.min_samples
        if not isinstance(base_warm, int):
            raise RuntimeError("min_samples nao foi normalizado.")
        if min_samples is not None:
            resolved_warm: int = min_samples
        elif window_size is not None:
            resolved_warm = min(base_warm, resolved_window)
        else:
            resolved_warm = base_warm
        return cls(window_size=resolved_window, k=resolved_k, min_samples=resolved_warm)


@dataclass(frozen=True, slots=True)
class LatencyAnomaly:
    """Resultado de avaliar uma unica latencia contra a janela atual.

    Attributes:
        latency_ms: amostra julgada.
        anomalous: `True` quando a amostra passou do limiar.
        warmed_up: `True` quando a janela ja tinha `min_samples` e a regra
            foi de fato aplicada. Durante o aquecimento fica `False`.
        baseline_count: quantas amostras havia na janela no momento da avaliacao,
            antes desta entrar.
        mean_ms: media da janela usada na avaliacao. `None` no aquecimento.
        stddev_ms: desvio padrao populacional da janela. `None` no aquecimento.
        threshold_ms: `mean_ms + k * stddev_ms`. `None` no aquecimento.
        z_score: `(latencia - media) / desvio`. `None` no aquecimento; infinito
            quando o desvio e zero e a amostra difere da media.
    """

    latency_ms: float
    anomalous: bool
    warmed_up: bool
    baseline_count: int
    mean_ms: float | None
    stddev_ms: float | None
    threshold_ms: float | None
    z_score: float | None


class LatencyAnomalyDetector:
    """Mantem as ultimas N latencias e aponta as que fogem da janela.

    Uso tipico::

        detector = LatencyAnomalyDetector()  # N e k vem do ambiente, ou do padrao
        for latency_ms in stream:
            decision = detector.observe(latency_ms)
            if decision.anomalous:
                ...
    """

    def __init__(self, config: LatencyAlertConfig | None = None) -> None:
        self.config = config if config is not None else LatencyAlertConfig.from_env()
        warm_up = self.config.min_samples
        if not isinstance(warm_up, int):
            raise RuntimeError("min_samples nao foi normalizado.")
        self._min_samples = warm_up
        # maxlen=N: append alem da capacidade remove o item da esquerda em O(1).
        self._samples: deque[float] = deque(maxlen=self.config.window_size)

    @property
    def window(self) -> tuple[float, ...]:
        """Copia imutavel da janela, da amostra mais antiga para a mais nova."""
        return tuple(self._samples)

    def observe(self, latency_ms: float) -> LatencyAnomaly:
        """Avalia `latency_ms` e, em seguida, a insere na janela.

        Args:
            latency_ms: latencia em milissegundos (>= 0 e finita).

        Returns:
            A decisao desta amostra. No aquecimento, `anomalous` e sempre
            `False`.

        Raises:
            ValueError: se a latencia nao for um numero finito >= 0. A amostra
            invalida nao entra na janela.
        """
        value = _require_latency(latency_ms)
        baseline_count = len(self._samples)
        warmed_up = baseline_count >= self._min_samples

        mean_ms: float | None = None
        stddev_ms: float | None = None
        threshold_ms: float | None = None
        z_score: float | None = None
        anomalous = False

        if warmed_up:
            # Desvio populacional: a janela *e* o conjunto recente, e `pstdev`
            # de uma janela constante e 0 (sem o caso especial de n < 2).
            mean_ms = statistics.fmean(self._samples)
            stddev_ms = statistics.pstdev(self._samples)
            threshold_ms = mean_ms + self.config.k * stddev_ms
            if stddev_ms == 0.0:
                # Sem dispersao o z nao e finito: +inf acima da media, -inf abaixo.
                if value == mean_ms:
                    z_score = 0.0
                else:
                    z_score = math.copysign(math.inf, value - mean_ms)
            else:
                z_score = (value - mean_ms) / stddev_ms
            # Cauda superior: latencia baixa nao e incidente. O limiar e
            # media + k * desvio, e empate com o limiar nao alerta.
            anomalous = value > threshold_ms

        # So depois da avaliacao. Se a janela ja tem N itens, o mais antigo sai.
        self._samples.append(value)

        return LatencyAnomaly(
            latency_ms=value,
            anomalous=anomalous,
            warmed_up=warmed_up,
            baseline_count=baseline_count,
            mean_ms=mean_ms,
            stddev_ms=stddev_ms,
            threshold_ms=threshold_ms,
            z_score=z_score,
        )


def _require_int(name: str, value: object) -> int:
    """Aceita `int` e rejeita `bool` (que e subclasse de `int`)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} deve ser um inteiro.")
    return value


def _require_latency(value: object) -> float:
    """Converte a latencia e recusa NaN, infinito e negativo."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("latency_ms deve ser numerico.")
    latency = float(value)
    if not math.isfinite(latency):
        raise ValueError("latency_ms deve ser um numero finito.")
    if latency < 0:
        raise ValueError("latency_ms nao pode ser negativo.")
    return latency


def _is_blank(value: str | None) -> bool:
    return value is None or value.strip() == ""


def _read_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if _is_blank(raw):
        return default
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} deve ser um inteiro, recebeu {raw!r}.") from exc


def _read_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if _is_blank(raw):
        return default
    try:
        return float(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} deve ser um numero, recebeu {raw!r}.") from exc
