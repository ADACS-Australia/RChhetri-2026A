"""
Runs diagnostics on a measurement set and generates plots and JSON data
"""

from functools import cached_property
import json
import logging
from pathlib import Path
from typing import Optional

import click
import numpy as np
import matplotlib

matplotlib.use("Agg")  # non-interactive backend, safe for scripting
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
from pydantic import BaseModel, field_validator

from needle.config.calibrate import CalibrationSolution
from needle.lib.casa import open_table, open_msmetadata
from needle.lib.logging import setup_logging
from needle.lib.validate import validate_path_ms
from needle.modules.needle_context import NeedleContext

logger = logging.getLogger(__name__)


class MSDiagnosticsOutput(BaseModel):
    antenna_amp_stats_plot: Path | None = None
    antenna_amp_stats_data: Path | None = None
    amp_phase_vs_time_plot: Path | None = None
    amp_phase_vs_channel_plot: Path | None = None
    waterfall_plot: Path | None = None
    antenna_positions_plot: Path | None = None
    flag_summary_plot: Path | None = None
    flag_summary_data: Path | None = None

    @property
    def all_files(self) -> list[Path]:
        return [getattr(self, p) for p in self.model_fields_set if getattr(self, p) is not None]

    @property
    def exists(self) -> bool:
        "True only if there are outputs and every one of them is on disk"
        files = self.all_files
        return bool(files) and all([p.exists() for p in files])


class MSDiagnostics(BaseModel):
    """Class to take care of MS Diagnostics computation"""

    ms: Path
    "Path to the measurement set to perform diagnostics for"
    output_dir: Path | None
    "Location to output the diagnostics to"
    spw: int = 0
    "Spectral window index to run diagnostics on"
    include_waterfall: bool = True
    "Whether to generate the time/frequency waterfall plot"
    _output: MSDiagnosticsOutput
    "Internally referenced MSDiagnosticsOutput object to store output paths"
    _output_dir: Path
    "Internally referenced output directory"

    @field_validator("ms")
    @classmethod
    def _valid_ms(cls, ms: Path) -> Path:
        validate_path_ms(ms)
        if not ms.exists():
            raise ValueError(f"Measurement set does not exist: {ms}")
        return ms

    def model_post_init(self, __context):
        if not self.output_dir:
            object.__setattr__(self, "_output_dir", self.ms.parent)
        else:
            object.__setattr__(self, "_output_dir", self.output_dir)
        self._output_dir.mkdir(parents=True, exist_ok=True, mode=0o770)
        object.__setattr__(self, "_output", MSDiagnosticsOutput())

    def expected_output(self) -> MSDiagnosticsOutput:
        "The output this would produce, whether or not the files exist yet"
        output = MSDiagnosticsOutput(**{name: getattr(self, name) for name in MSDiagnosticsOutput.model_fields})
        if not self.include_waterfall:
            output.waterfall_plot = None
        return output

    @property
    def tb_query(self):
        "Query to use for subtable creation"
        return f"DATA_DESC_ID=={self.spw}"

    @property
    def amp_phase_vs_time_plot(self) -> Path:
        return self.output_dir / f"{self.ms.stem}_amp_phase_vs_time.pdf"

    @property
    def amp_phase_vs_channel_plot(self) -> Path:
        return self.output_dir / f"{self.ms.stem}_amp_phase_vs_channel.pdf"

    @property
    def waterfall_plot(self) -> Path:
        return self.output_dir / f"{self.ms.stem}_waterfall.png"

    @property
    def antenna_positions_plot(self) -> Path:
        return self.output_dir / f"{self.ms.stem}_antenna_positions.png"

    @property
    def flag_summary_plot(self) -> Path:
        return self.output_dir / f"{self.ms.stem}_flag_summary.png"

    @property
    def flag_summary_data(self) -> Path:
        return self.output_dir / f"{self.ms.stem}_flag_summary.json"

    @property
    def antenna_amp_stats_plot(self) -> Path:
        return self.output_dir / f"{self.ms.stem}_antenna_amp_stats.png"

    @property
    def antenna_amp_stats_data(self) -> Path:
        return self.output_dir / f"{self.ms.stem}_antenna_amp_stats.json"

    @cached_property
    def _active_antenna_indices(self) -> list[int]:
        """Antenna indices that actually appear in the data."""
        with open_table(self.ms) as tb:
            ant1 = tb.getcol("ANTENNA1")
            ant2 = tb.getcol("ANTENNA2")
        all_indices = np.union1d(ant1, ant2)
        return list(all_indices)

    @cached_property
    def _inactive_antenna_names(self) -> list[str]:
        with open_msmetadata(self.ms) as md:
            all_names = md.antennanames()
        return [all_names[i] for i in range(len(all_names)) if i not in self._active_antenna_indices]

    @cached_property
    def _antenna_names(self):
        """Return list of antenna names from an MS."""
        with open_msmetadata(self.ms) as md:
            all_names = md.antennanames()
        return [all_names[i] for i in self._active_antenna_indices]

    @cached_property
    def _antenna_colors(self):
        """Return n distinct colors cycling through a colormap."""
        cmap = plt.get_cmap("plasma")
        n = len(self._antenna_names)
        return [cmap(i / (n - 1)) for i in range(n)]

    def to_output(self) -> MSDiagnosticsOutput:
        return self._output

    def amp_phase_vs_time(self, corr=0, avg_channels=True):
        """Plot amplitude and phase vs. time, eight antennas per page in a PDF.

        :param corr: Correlation index (0 = RR or XX)
        :param avg_channels: Average amplitude across channels (phase uses a narrow coherent band around centre)
        """
        logger.debug("Diagnostics: amp_phase_vs_time")
        with open_table(self.ms) as tb:
            subtb = tb.query(self.tb_query)
            data = subtb.getcol("DATA")  # (ncorr, nchan, nrow)
            flags = subtb.getcol("FLAG")  # (ncorr, nchan, nrow)
            times = subtb.getcol("TIME")  # (nrow,)
            ant1 = subtb.getcol("ANTENNA1")  # (nrow,)
            ant2 = subtb.getcol("ANTENNA2")  # (nrow,)
            subtb.close()

        # Apply flags to selected correlation
        d = data[corr].astype(complex)  # (nchan, nrow)
        f = flags[corr]  # (nchan, nrow)
        d = np.where(f, np.nan + 0j, d)

        nchan = d.shape[0]
        center = nchan // 2
        d_center = d[center]
        if avg_channels:
            # Scalar (non-coherent) mean of amplitudes avoids channel phase cancellation
            abs_d = np.abs(d)
            counts = np.sum(~np.isnan(abs_d), axis=0)
            amp = np.where(counts > 0, np.nansum(abs_d, axis=0) / np.maximum(counts, 1), np.nan)
        else:
            amp = np.abs(d_center)

        # Coherently average a narrow band around the centre channel to improve phase SNR
        # without averaging over enough bandwidth to cause phase-slope cancellation
        band_n = max(1, int(round(nchan * PHASE_BAND_FRACTION)))
        band_lo = max(0, min(center - band_n // 2, nchan - band_n))
        band = d[band_lo : band_lo + band_n]
        band_counts = np.sum(~np.isnan(band), axis=0)
        d_band = np.where(
            band_counts > 0,
            np.nansum(band, axis=0) / np.maximum(band_counts, 1),
            np.nan + 0j,
        )
        phase = np.angle(d_band, deg=True)

        t0 = np.nanmin(times)
        t_minutes = (times - t0) / 60.0

        flags_corr = flags[corr]

        def _pair_mask(ant_a: int, ant_b: int):
            direct = (ant1 == ant_a) & (ant2 == ant_b)
            if np.any(direct):
                return direct, 1
            reverse = (ant1 == ant_b) & (ant2 == ant_a)
            if np.any(reverse):
                return reverse, -1
            return None, 0

        def _pair_usable(mask) -> float:
            return 1.0 - float(np.mean(flags_corr[:, mask]))

        def _phase_coherence(mask) -> float:
            vals = d_band[mask]
            ts = times[mask]
            valid = np.isfinite(vals)
            if np.count_nonzero(valid) < 2:
                return 0.0
            order = np.argsort(ts[valid], kind="stable")
            v = vals[valid][order]
            products = v[1:] * np.conj(v[:-1])
            mags = np.abs(v[1:]) * np.abs(v[:-1])
            good = mags > 0
            if not np.any(good):
                return 0.0
            return float(np.abs(np.mean(products[good] / mags[good])))

        pair_score_cache: dict[tuple[int, int], float] = {}

        def _pair_score(ant_a: int, ant_b: int) -> float:
            key = tuple(sorted((int(ant_a), int(ant_b))))
            if key in pair_score_cache:
                return pair_score_cache[key]
            mask, _ = _pair_mask(ant_a, ant_b)
            if mask is None:
                score = 0.0
            else:
                score = _pair_usable(mask) * _phase_coherence(mask)
            pair_score_cache[key] = score
            return score

        active = self._active_antenna_indices
        names_by_idx = dict(zip(active, self._antenna_names))

        # Choose the reference antenna whose baselines to all other antennas are
        # most usable and phase-coherent (rather than just brightest).
        candidate_scores = []
        for ref in active:
            others = [idx for idx in active if idx != ref]
            if not others:
                candidate_scores.append((0.0, ref))
                continue
            scores = [_pair_score(ref, idx) for idx in others]
            candidate_scores.append((float(np.mean(scores)), ref))
        candidate_scores.sort(key=lambda item: (-item[0], item[1]))

        if candidate_scores:
            ref_idx = candidate_scores[0][1]
            ref_candidates = [idx for _, idx in candidate_scores if idx != ref_idx]
            if ref_candidates:
                partner_for_ref = max(ref_candidates, key=lambda idx: (_pair_score(ref_idx, idx), -idx))
            else:
                partner_for_ref = ref_idx
        else:
            ref_idx = active[0]
            partner_for_ref = ref_idx
        logger.info(f"Using reference antenna: {names_by_idx.get(ref_idx, ref_idx)}")

        antenna_plots = []
        for i, (ant_idx, name) in enumerate(zip(self._active_antenna_indices, self._antenna_names)):
            partner = ref_idx if ant_idx != ref_idx else partner_for_ref
            mask, sign = _pair_mask(ant_idx, partner)

            # Fall back to the first available baseline if this pair is absent
            if mask is None:
                ant_mask = (ant1 == ant_idx) | (ant2 == ant_idx)
                other = np.where(ant1 == ant_idx, ant2, ant1)
                cross_mask = ant_mask & (other != ant_idx)
                if not np.any(cross_mask):
                    cross_mask = ant_mask
                if not np.any(cross_mask):
                    continue
                partner = int(other[cross_mask][0])
                mask, sign = _pair_mask(ant_idx, partner)
                if mask is None:
                    continue

            amp_vals = amp[mask]
            phase_vals = phase[mask]
            if sign < 0:
                phase_vals = -phase_vals
            partner_name = names_by_idx.get(partner, str(partner))
            antenna_plots.append(
                {
                    "name": name,
                    "baseline": f"{name}–{partner_name}",
                    "x": t_minutes[mask],
                    "amp": amp_vals,
                    "phase": phase_vals,
                    "color": self._antenna_colors[i],
                }
            )

        with PdfPages(self.amp_phase_vs_time_plot) as pdf:
            for start in range(0, len(antenna_plots), ANTENNAS_PER_PDF_PAGE):
                fig = _amp_phase_page(
                    antenna_plots[start : start + ANTENNAS_PER_PDF_PAGE],
                    xlabel="Time (minutes from start)",
                    quantity="Time",
                    title_suffix=f"(spw={self.spw}, corr={corr})",
                    xlim=(t_minutes.min(), t_minutes.max()),
                    amp_style="scatter",
                    phase_style="scatter",
                )
                _save_pdf_page(fig, pdf)

        logger.info(f"Saved plot: {self.amp_phase_vs_time_plot}")
        self._output.amp_phase_vs_time_plot = self.amp_phase_vs_time_plot

    def amp_phase_vs_channel(self, corr=0, avg_time=True):
        """Plot amplitude and phase vs. frequency, eight antennas per page in a PDF."""
        logger.debug("Diagnostics: amp_phase_vs_channel")
        with open_table(self.ms) as tb:
            subtb = tb.query(self.tb_query)
            data = subtb.getcol("DATA")  # (ncorr, nchan, nrow)
            flags = subtb.getcol("FLAG")
            ant1 = subtb.getcol("ANTENNA1")
            subtb.close()

        with open_table(self.ms / "SPECTRAL_WINDOW") as tb:
            freqs_hz = np.asarray(tb.getcell("CHAN_FREQ", self.spw)).ravel()
        freqs_mhz = freqs_hz / 1e6

        d = data[corr].astype(complex)  # (nchan, nrow)
        f = flags[corr]
        d = np.where(f, np.nan + 0j, d)
        abs_d = np.abs(d)

        antenna_plots = []
        for i, name in enumerate(self._antenna_names):
            mask = ant1 == self._active_antenna_indices[i]  # use actual MS antenna index
            if not np.any(mask):
                continue
            d_ant = d[:, mask]  # (nchan, nrows_for_ant)
            if avg_time:
                # Scalar mean amplitude avoids complex phase cancellation
                abs_ant = abs_d[:, mask]
                counts = np.sum(~np.isnan(abs_ant), axis=1)
                amp_vals = np.where(
                    counts > 0, np.nansum(abs_ant, axis=1) / np.maximum(counts, 1), np.nan
                )
                complex_counts = np.sum(~np.isnan(d_ant), axis=1)
                d_mean = np.where(
                    complex_counts > 0,
                    np.nansum(d_ant, axis=1) / np.maximum(complex_counts, 1),
                    np.nan + 0j,
                )
                phase_vals = np.angle(d_mean, deg=True)
            else:
                d_ant = d_ant[:, 0]
                amp_vals = np.abs(d_ant)
                phase_vals = np.angle(d_ant, deg=True)
            antenna_plots.append(
                {
                    "name": name,
                    "x": freqs_mhz,
                    "amp": amp_vals,
                    "phase": phase_vals,
                    "color": self._antenna_colors[i],
                }
            )

        with PdfPages(self.amp_phase_vs_channel_plot) as pdf:
            for start in range(0, len(antenna_plots), ANTENNAS_PER_PDF_PAGE):
                fig = _amp_phase_page(
                    antenna_plots[start : start + ANTENNAS_PER_PDF_PAGE],
                    xlabel="Frequency (MHz)",
                    quantity="Frequency",
                    title_suffix=f"(spw={self.spw}, corr={corr})",
                    xlim=(freqs_mhz.min(), freqs_mhz.max()),
                    amp_style="line",
                    phase_style="scatter",
                )
                _save_pdf_page(fig, pdf)

        logger.info(f"Saved plot: {self.amp_phase_vs_channel_plot}")
        self._output.amp_phase_vs_channel_plot = self.amp_phase_vs_channel_plot

    def waterfall(self, corr=0):
        """Plot flux density over time (x-axis) and frequency (y-axis) as a waterfall plot.

        Values are the mean visibility amplitude across baselines for each time and channel.

        :param corr: Correlation index (0 = RR or XX)
        """
        logger.debug("Diagnostics: waterfall")
        with open_table(self.ms) as tb:
            subtb = tb.query(self.tb_query)
            data = subtb.getcol("DATA")  # (ncorr, nchan, nrow)
            flags = subtb.getcol("FLAG")
            times = subtb.getcol("TIME")  # (nrow,)
            subtb.close()

        with open_table(self.ms / "SPECTRAL_WINDOW") as tb:
            freqs_hz = np.asarray(tb.getcell("CHAN_FREQ", self.spw)).ravel()

        amp = np.abs(data[corr].astype(complex))  # (nchan, nrow)
        amp = np.where(flags[corr], np.nan, amp)

        # Group rows by timestamp and average across baselines per channel
        order = np.argsort(times, kind="stable")
        sorted_times = times[order]
        unique_times, starts = np.unique(sorted_times, return_index=True)
        amp_sorted = amp[:, order]

        counts = np.add.reduceat((~np.isnan(amp_sorted)).astype(int), starts, axis=1)
        sums = np.add.reduceat(np.nan_to_num(amp_sorted, nan=0.0), starts, axis=1)
        waterfall = np.where(counts > 0, sums / np.maximum(counts, 1), np.nan)  # (nchan, ntime)

        t_minutes = (unique_times - unique_times[0]) / 60.0
        freqs_mhz = freqs_hz / 1e6

        fig, ax = plt.subplots(figsize=(12, 7))
        mesh = ax.pcolormesh(
            t_minutes,
            freqs_mhz,
            np.ma.masked_invalid(waterfall),
            shading="nearest",
            cmap="viridis",
        )
        fig.colorbar(mesh, ax=ax, label="Flux density (Jy)")
        ax.set_xlabel("Time (minutes from start)")
        ax.set_ylabel("Frequency (MHz)")
        ax.set_title(f"Waterfall: Flux Density vs Time and Frequency  (spw={self.spw}, corr={corr})")

        _save_fig(fig, self.waterfall_plot)
        self._output.waterfall_plot = self.waterfall_plot

    def antenna_positions(self):
        """Plot antenna positions (ENU) with names labelled."""
        logger.debug("Diagnostics: antenna_positions")
        with open_table(self.ms / "ANTENNA") as tb:
            positions = tb.getcol("POSITION")  # (3, nant) ITRF XYZ
            names = tb.getcol("NAME")

        # Convert to approximate ENU relative to array centre
        xyz = positions.T  # (nant, 3)
        mean = xyz.mean(axis=0)
        dxyz = xyz - mean

        # Simple rotation to East-North (ignores curvature, fine for diagnostic)
        lat = np.arctan2(mean[2], np.sqrt(mean[0] ** 2 + mean[1] ** 2))
        lon = np.arctan2(mean[1], mean[0])
        slat, clat = np.sin(lat), np.cos(lat)
        slon, clon = np.sin(lon), np.cos(lon)

        east = -slon * dxyz[:, 0] + clon * dxyz[:, 1]
        north = -slat * clon * dxyz[:, 0] - slat * slon * dxyz[:, 1] + clat * dxyz[:, 2]

        fig, ax = plt.subplots(figsize=(8, 8))
        ax.scatter(east, north, s=60, zorder=3, color="steelblue", edgecolors="navy", lw=0.5)

        for i, name in enumerate(names):
            ax.annotate(name, (east[i], north[i]), textcoords="offset points", xytext=(5, 5), fontsize=7, color="black")

        ax.set_xlabel("East (m)")
        ax.set_ylabel("North (m)")
        ax.set_title("Antenna Positions (ENU)")
        ax.set_aspect("equal")
        ax.grid(True, alpha=0.3)

        _save_fig(fig, self.antenna_positions_plot)
        self._output.antenna_positions_plot = self.antenna_positions_plot

    def flag_summary(self):
        """
        Compute and plot flagging fraction per antenna. Writes summary JSON.
        """
        logger.debug("Diagnostics: flag_summary")
        with open_table(self.ms) as tb:
            flags = tb.getcol("FLAG")
            ant1 = tb.getcol("ANTENNA1")
            ant2 = tb.getcol("ANTENNA2")

        nant = len(self._antenna_names)
        ant_flagged = np.zeros(nant)
        ant_total = np.zeros(nant)
        for i, (idx, _) in enumerate(zip(self._active_antenna_indices, self._antenna_names)):
            mask = (ant1 == idx) | (ant2 == idx)
            ant_total[i] = flags[:, :, mask].size
            ant_flagged[i] = flags[:, :, mask].sum()

        ant_frac = np.zeros(nant)
        nonzero = ant_total > 0
        ant_frac[nonzero] = ant_flagged[nonzero] / ant_total[nonzero] * 100
        overall = flags.sum() / flags.size * 100
        summary = {
            "overall_flagged_pct": round(float(overall), 2),
            "antenna": {name: round(float(ant_frac[i]), 2) for i, name in enumerate(self._antenna_names)},
            "inactive_antennas": self._inactive_antenna_names,
        }

        # Plot
        fig, ax = plt.subplots(figsize=(14, 5))
        ax.bar(range(nant), ant_frac, color="steelblue", edgecolor="navy", lw=0.5)
        ax.set_xticks(range(nant))
        ax.set_xticklabels(self._antenna_names, rotation=45, ha="right", fontsize=8)
        ax.set_ylabel("Flagged (%)")
        ax.set_title(
            f"Flagging Fraction per Antenna " f"({nant}/{nant + len(self._inactive_antenna_names)} antennas active)"
        )
        ax.set_ylim(0, 105)
        ax.grid(True, axis="y", alpha=0.3)

        if self._inactive_antenna_names:
            fig.text(
                0.5,
                -0.02,
                f"Inactive antennas (no data): {', '.join(self._inactive_antenna_names)}",
                ha="center",
                fontsize=8,
                color="grey",
                style="italic",
            )

        _save_fig(fig, self.flag_summary_plot)
        self._output.flag_summary_plot = self.flag_summary_plot

        # To JSON
        with open(self.flag_summary_data, "w") as f:
            json.dump(summary, f, indent=2)
        self._output.flag_summary_data = self.flag_summary_data
        logger.info(f"Saved flag summary JSON: {self.flag_summary_data}")

        return summary

    def antenna_amp_stats(self, datacolumn="DATA"):
        """Plot per-antenna amplitude statistics as a bar chart with error bars."""
        logger.debug("Diagnostics: antenna_amp_stats")
        with open_table(self.ms) as tb:
            subtb = tb.query(self.tb_query)
            data = subtb.getcol(datacolumn)
            flags = subtb.getcol("FLAG")
            ant1 = subtb.getcol("ANTENNA1")
            subtb.close()

        data = np.where(flags, np.nan, np.abs(data))
        means, stds, names = [], [], []
        for i, name in enumerate(self._antenna_names):
            mask = ant1 == self._active_antenna_indices[i]  # use actual MS antenna index
            if not np.any(mask):
                continue
            vals = data[:, :, mask].flatten()
            vals = vals[~np.isnan(vals)]
            if len(vals) == 0:
                continue
            means.append(vals.mean())
            stds.append(vals.std())
            names.append(name)

        x = np.arange(len(names))
        fig, ax = plt.subplots(figsize=(14, 5))
        ax.bar(
            x,
            means,
            yerr=stds,
            color="steelblue",
            edgecolor="navy",
            lw=0.5,
            error_kw={"elinewidth": 1, "capsize": 3, "ecolor": "navy"},
        )
        ax.set_xticks(x)
        ax.set_xticklabels(names, rotation=45, ha="right", fontsize=8)
        ax.set_ylabel("Amplitude")
        ax.set_title(f"Per-Antenna Amplitude Statistics ({datacolumn}, spw={self.spw})")
        ax.grid(True, axis="y", alpha=0.3)

        _save_fig(fig, self.antenna_amp_stats_plot)
        self._output.antenna_amp_stats_plot = self.antenna_amp_stats_plot

        stats = {
            name: {
                "mean": round(float(means[i]), 6),
                "std": round(float(stds[i]), 6),
            }
            for i, name in enumerate(names)
        }

        with open(self.antenna_amp_stats_data, "w") as f:
            json.dump(stats, f, indent=2)
        logger.info(f"Saved antenna amp stats JSON: {self.antenna_amp_stats_data}")
        self._output.antenna_amp_stats_data = self.antenna_amp_stats_data

    def run_all_diagnostics(self):
        """Run all available diagnostics using the supplied tables"""
        logger.info(f"Running diagnostics on: {self.ms}")
        logger.debug(f"Output directory: {self.output_dir}\n")

        self.antenna_positions()
        self.flag_summary()
        self.amp_phase_vs_time()
        self.amp_phase_vs_channel()
        if self.include_waterfall:
            self.waterfall()
        self.antenna_amp_stats()


class MSDiagnosticsContext(NeedleContext):
    """Wraps execution of MS Diagnostics"""

    ms: Path
    "Path to the measurement set to perform diagnostics for"
    output_dir: Path | None = None
    "Location to output the diagnostics to"
    include_waterfall: bool = True
    "Whether to generate the time/frequency waterfall plot"

    @field_validator("ms")
    @classmethod
    def _valid_ms(cls, ms: Path) -> Path:
        validate_path_ms(ms)
        return ms

    def execute(self) -> MSDiagnostics:
        msd = MSDiagnostics(ms=self.ms, output_dir=self.output_dir, include_waterfall=self.include_waterfall)
        msd.run_all_diagnostics()
        return msd

    @property
    def output(self) -> MSDiagnosticsOutput:
        return MSDiagnostics(
            ms=self.ms, output_dir=self.output_dir, include_waterfall=self.include_waterfall
        ).expected_output()


class CalDiagnosticsOutput(BaseModel):
    gain_caltable_plot: Path | None = None
    bandpass_caltable_plot: Path | None = None

    @property
    def all_files(self) -> list[Path]:
        return [getattr(self, p) for p in self.model_fields_set if getattr(self, p) is not None]

    @property
    def exists(self) -> bool:
        "True only if there are outputs and every one of them is on disk"
        files = self.all_files
        return bool(files) and all(p.exists() for p in files)


class CalDiagnostics(BaseModel):
    """Class to take care of Calibration Solution Diagnostics computation"""

    solution: CalibrationSolution
    "The gain/bandpass calibration solution pair to diagnose"
    output_dir: Path | None = None
    "Location to output the diagnostics to"
    _output: CalDiagnosticsOutput
    "Internally referenced CalDiagnosticsOutput object to store output paths"
    _output_dir: Path
    "Internally referenced output directory"

    def model_post_init(self, __context):
        if not self.output_dir:
            object.__setattr__(self, "_output_dir", self.solution.gcal.parent)
        else:
            object.__setattr__(self, "_output_dir", self.output_dir)
        self._output_dir.mkdir(parents=True, exist_ok=True, mode=0o770)
        object.__setattr__(self, "_output", CalDiagnosticsOutput())

    def expected_output(self) -> MSDiagnosticsOutput:
        "The output this would produce, whether or not the files exist yet"
        return CalDiagnosticsOutput(**{name: getattr(self, name) for name in CalDiagnosticsOutput.model_fields})

    @property
    def gcal(self) -> Path:
        return self.solution.gcal

    @property
    def bpcal(self) -> Path:
        return self.solution.bpcal

    @property
    def gain_caltable_plot(self) -> Path:
        return self.output_dir / f"{self.gcal.stem}_gain_caltable.png"

    @property
    def bandpass_caltable_plot(self) -> Path:
        return self.output_dir / f"{self.bpcal.stem}_bandpass_caltable.pdf"

    @cached_property
    def _active_antenna_indices(self) -> list[int]:
        """Antenna indices that actually appear in the gain solution."""
        with open_table(self.gcal) as tb:
            ant1 = tb.getcol("ANTENNA1")
        return list(np.unique(ant1))

    @cached_property
    def _antenna_names(self) -> list[str]:
        with open_table(self.gcal / "ANTENNA") as tb:
            all_names = tb.getcol("NAME")
        return [all_names[i] for i in self._active_antenna_indices]

    @cached_property
    def _antenna_colors(self):
        cmap = plt.get_cmap("plasma")
        n = len(self._antenna_names)
        return [cmap(i / (n - 1)) for i in range(n)]

    def to_output(self) -> CalDiagnosticsOutput:
        return self._output

    def gain_caltable(self):
        """Plot gain caltable amplitude and phase per antenna."""
        logger.debug("Diagnostics: gain_caltable")
        with open_table(self.gcal) as tb:
            gains = tb.getcol("CPARAM")
            flags = tb.getcol("FLAG")
            ant_col = tb.getcol("ANTENNA1")

        names, amps, phases = [], [], []
        for idx, name in zip(self._active_antenna_indices, self._antenna_names):
            mask = (ant_col == idx) & ~flags[0, 0, :]
            if not np.any(mask):
                continue
            g = gains[0, 0, mask]
            amps.append(float(np.abs(g).mean()))
            phases.append(float(np.angle(g, deg=True).mean()))
            names.append(name)

        x = np.arange(len(names))
        colors = [self._antenna_colors[self._antenna_names.index(n)] for n in names]
        amp_array = np.array(amps)
        phase_array = np.array(phases)
        amp_pad = (amp_array.max() - amp_array.min()) * 0.5 or 0.01
        phase_pad = (phase_array.max() - phase_array.min()) * 0.5 or 1.0

        fig, axes = _amp_phase_fig(
            xlabel="Antenna",
            title_amp="Gain Amplitude — pol 0",
            title_phase="Gain Phase — pol 0",
        )
        axes[0].bar(x, amps, color=colors, edgecolor="navy", lw=0.5)
        axes[0].set_ylim(amp_array.min() - amp_pad, amp_array.max() + amp_pad)

        axes[1].bar(x, phases, color=colors, edgecolor="navy", lw=0.5)
        axes[1].set_ylim(phase_array.min() - phase_pad, phase_array.max() + phase_pad)
        axes[1].set_xticks(x)
        axes[1].set_xticklabels(names, rotation=45, ha="right", fontsize=8)

        _save_fig(fig, self.gain_caltable_plot)
        self._output.gain_caltable_plot = self.gain_caltable_plot

    def bandpass_caltable(self):
        """Plot bandpass caltable amplitude and phase vs. channel, eight antennas per page in a PDF."""
        logger.debug("Diagnostics: bandpass_caltable")
        with open_table(self.bpcal) as tb:
            gains = tb.getcol("CPARAM")
            flags = tb.getcol("FLAG")
            ant_col = tb.getcol("ANTENNA1")

        nchan = gains.shape[1]
        channels = np.arange(nchan)

        antenna_plots = []
        for i, name in enumerate(self._antenna_names):
            mask = ant_col == self._active_antenna_indices[i]
            if not np.any(mask):
                continue
            g = gains[0][:, mask]  # (nchan, nrows_for_ant)
            fl = flags[0][:, mask]
            g = np.where(fl, np.nan + 0j, g)
            g_mean = np.nanmean(g, axis=1)  # (nchan,)
            antenna_plots.append(
                {
                    "name": name,
                    "x": channels,
                    "amp": np.abs(g_mean),
                    "phase": np.angle(g_mean, deg=True),
                    "color": self._antenna_colors[i],
                }
            )

        with PdfPages(self.bandpass_caltable_plot) as pdf:
            for start in range(0, len(antenna_plots), ANTENNAS_PER_PDF_PAGE):
                fig = _amp_phase_page(
                    antenna_plots[start : start + ANTENNAS_PER_PDF_PAGE],
                    xlabel="Channel",
                    quantity="Channel",
                    title_suffix="(pol 0)",
                    xlim=(channels.min(), channels.max()),
                    amp_style="line",
                    phase_style="scatter",
                )
                _save_pdf_page(fig, pdf)

        logger.info(f"Saved plot: {self.bandpass_caltable_plot}")
        self._output.bandpass_caltable_plot = self.bandpass_caltable_plot

    def run_all_diagnostics(self):
        logger.info(f"Running calibration diagnostics on: {self.gcal}, {self.bpcal}")
        logger.debug(f"Output directory: {self.output_dir}\n")
        self.gain_caltable()
        self.bandpass_caltable()


class CalDiagnosticsContext(NeedleContext):
    """Wraps execution of Calibration Solution Diagnostics"""

    solution: CalibrationSolution
    output_dir: Path | None = None

    def execute(self) -> CalDiagnostics:
        cd = CalDiagnostics(solution=self.solution, output_dir=self.output_dir)
        cd.run_all_diagnostics()
        return cd

    @property
    def output(self) -> CalDiagnosticsOutput:
        return CalDiagnostics(solution=self.solution, output_dir=self.output_dir).expected_output()


ANTENNAS_PER_PDF_PAGE = 8
PHASE_BAND_FRACTION = 0.1


def _amp_phase_page(
    antennas: list[dict],
    xlabel: str,
    quantity: str,
    title_suffix: str,
    xlim: tuple[float, float],
    amp_style: str = "line",
    phase_style: str = "scatter",
) -> plt.Figure:
    """Create a compact page of amplitude/phase subplots for up to eight antennas."""
    nrows = len(antennas)
    fig, axes = plt.subplots(nrows, 2, figsize=(14, 2.2 * nrows), sharex="col", squeeze=False)

    for row, ant in enumerate(antennas):
        amp_ax, phase_ax = axes[row]
        for ax, values, kind, style in (
            (amp_ax, ant["amp"], "Amplitude", amp_style),
            (phase_ax, ant["phase"], "Phase", phase_style),
        ):
            if style == "scatter":
                ax.scatter(ant["x"], values, s=3, color=ant["color"], alpha=0.8)
            else:
                ax.plot(ant["x"], values, color=ant["color"], lw=0.8, alpha=0.8)
            baseline = f" (baseline {ant['baseline']})" if ant.get("baseline") else ""
            ax.set_title(f"{ant['name']}{baseline}: {kind} vs {quantity}  {title_suffix}", fontsize=9)
            ax.grid(True, alpha=0.3)
            ax.tick_params(labelsize=7)
            ax.set_xlim(*xlim)
        amp_ax.set_ylabel("Amplitude", fontsize=8)
        phase_ax.set_ylabel("Phase (deg)", fontsize=8)
        phase_ax.set_ylim(-185, 185)

    axes[-1, 0].set_xlabel(xlabel, fontsize=8)
    axes[-1, 1].set_xlabel(xlabel, fontsize=8)
    return fig


def _amp_phase_fig(xlabel: str, title_amp: str, title_phase: str) -> tuple[plt.Figure, np.ndarray]:
    fig, axes = plt.subplots(2, 1, figsize=(12, 7), sharex=True)
    axes[0].set_ylabel("Amplitude")
    axes[0].set_title(title_amp)
    axes[0].grid(True, alpha=0.3)
    axes[1].set_ylabel("Phase (deg)")
    axes[1].set_xlabel(xlabel)
    axes[1].set_title(title_phase)
    axes[1].set_ylim(-185, 185)
    axes[1].grid(True, alpha=0.3)
    return fig, axes


def _save_fig(fig: plt.Figure, path: Path):
    plt.tight_layout()
    fig.savefig(path, dpi=150, bbox_inches="tight")
    logger.info(f"Saved plot: {path}")
    plt.close(fig)


def _save_pdf_page(fig: plt.Figure, pdf: PdfPages):
    plt.tight_layout(pad=0.5)
    pdf.savefig(fig, bbox_inches="tight")
    plt.close(fig)


def run_diagnostics(ctx: MSDiagnosticsContext | CalDiagnosticsContext) -> MSDiagnosticsOutput | CalDiagnosticsOutput:
    """Runs all diagnostics and returns the output object

    :param ctx: The DiagnosticsContext object
    :return: The DiagnosticsOutput object - contains paths of output files.
    """
    return ctx.execute().to_output()


@click.command(
    name="diagnostics",
    help="Run diagnostics on a measurement set. Optionally supply bandpass/gain calibrators. Plots and data are written to files.",
)
@click.option(
    "--ms",
    type=click.Path(dir_okay=True, file_okay=False, exists=True, path_type=Path),
    required=True,
    help="The path to measurement set",
)
@click.option(
    "--output-dir",
    "-o",
    type=click.Path(exists=False, path_type=Path),
    default=None,
    help="Directory to write the output diagnostics to. If not supplied, will use the parent of the MS",
)
@click.option(
    "--log-level",
    "--log_level",
    "-l",
    type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]),
    default="INFO",
    help="The minimum threshold logging level",
)
def _ms_diagnostics(ms: Path, gcal: Path, bpcal: Path, output_dir: Optional[Path], log_level: str):
    setup_logging(log_level)
    ctx = MSDiagnosticsContext(
        ms=ms,
        gcal=gcal,
        bpcal=bpcal,
        output_dir=output_dir,
    )
    run_diagnostics(ctx)


@click.command(
    name="diagnostics",
    help="Run diagnostics on a measurement set. Optionally supply bandpass/gain calibrators. Plots and data are written to files.",
)
@click.option(
    "--gcal",
    "-g",
    type=click.Path(exists=False, path_type=Path),
    default=None,
    help="The path to the gain cal solution. Optional.",
)
@click.option(
    "--bpcal",
    "-b",
    type=click.Path(exists=False, path_type=Path),
    default=None,
    help="The path to the bandpass cal solution. Optional.",
)
@click.option(
    "--output-dir",
    "-o",
    type=click.Path(exists=False, path_type=Path),
    default=None,
    help="Directory to write the output diagnostics to. If not supplied, will use the parent of the MS",
)
@click.option(
    "--log-level",
    "--log_level",
    "-l",
    type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]),
    default="INFO",
    help="The minimum threshold logging level",
)
def _cal_diagnostics(gcal: Path, bpcal: Path, output_dir: Optional[Path], log_level: str):
    setup_logging(log_level)
    ctx = CalDiagnosticsContext(solution=CalibrationSolution(gcal=gcal, bpcal=bpcal), output_dir=output_dir)
    run_diagnostics(ctx)


entrypoint = click.Group(
    name="calibrate",
    help="""Calibration steps on a measurement set

    ms :: Run diagnostics on a measurement set
    cal :: Run diagnostics on a calibration solution set
    """,
)
for _cmd in (_ms_diagnostics, _cal_diagnostics):
    entrypoint.add_command(_cmd)

if __name__ == "__main__":
    entrypoint()
