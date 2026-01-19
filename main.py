#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import time
import math
import csv
import random
import threading
import queue
import statistics
import tkinter as tk
from tkinter import ttk, filedialog, messagebox


# 1) Робастные методы: MAD + IQR + EWMA

def _is_nan(x):
    return isinstance(x, float) and math.isnan(x)


def mad(values):
    vals = [v for v in values if v is not None and not _is_nan(v)]
    if not vals:
        return 0.0
    m = statistics.median(vals)
    dev = [abs(v - m) for v in vals]
    return float(statistics.median(dev))


def iqr_filter(values, multiplier=1.5):
    vals = [v for v in values if v is not None and not _is_nan(v)]
    if len(vals) < 3:
        return [None if v is None or _is_nan(v) else v for v in values]

    if all(math.isclose(vals[0], v, rel_tol=1e-9, abs_tol=1e-12) for v in vals):
        return [v for v in values]

    q75, q25 = statistics.quantiles(vals, n=4)[2], statistics.quantiles(vals, n=4)[0]
    iqr = q75 - q25
    lower_bound = q25 - multiplier * iqr
    upper_bound = q75 + multiplier * iqr

    out = []
    for v in values:
        if v is None or _is_nan(v):
            out.append(None)
        elif v < lower_bound or v > upper_bound:
            out.append(None)
        else:
            out.append(v)
    return out


def aggregate_median(values):
    vals = [v for v in values if v is not None and not _is_nan(v)]
    if not vals:
        return None
    return float(statistics.median(vals))


def ewma(values, alpha=0.2):
    out = []
    s = None
    for v in values:
        if v is None:
            out.append(None)
            continue
        if s is None:
            s = v
        else:
            s = alpha * v + (1.0 - alpha) * s
        out.append(s)
    return out


# 2) Сетка времени + интерполяция

def build_time_grid(series_list, dt=0.1):
    t_max = 0.0
    for s in series_list:
        if s:
            t_max = max(t_max, s[-1][0])

    if t_max <= 0.0:
        return [0.0]

    n = int(math.ceil(t_max / dt)) + 1
    return [round(i * dt, 10) for i in range(n)]


def interp_linear(series, t):
    if not series:
        return None
    if t < series[0][0] or t > series[-1][0]:
        return None

    lo, hi = 0, len(series) - 1
    while lo <= hi:
        mid = (lo + hi) // 2
        tm = series[mid][0]
        if tm < t:
            lo = mid + 1
        elif tm > t:
            hi = mid - 1
        else:
            return float(series[mid][1])

    i = max(1, lo)
    t0, v0 = series[i - 1]
    t1, v1 = series[i]
    if t1 == t0:
        return float(v0)

    w = (t - t0) / (t1 - t0)
    return float(v0 + w * (v1 - v0))


# 3) Анализ

def build_average_series_time_sync(data_store, keys, dt=0.1, ewma_alpha=0.2):
    series_list = []
    for k in keys:
        s = data_store.get(k, {}).get("raw", [])
        if s:
            series_list.append(s)
    if not series_list:
        return [], {}

    grid = build_time_grid(series_list, dt=dt)
    if not grid:
        return [], {}

    per_exp = {}
    clean_by_exp = {}

    for k in keys:
        raw = data_store.get(k, {}).get("raw", [])
        clean_raw = data_store.get(k, {}).get("clean_raw", [])
        meta = data_store.get(k, {}).get("meta", {})

        clean_series = [(t, v) for (t, v) in clean_raw if v is not None]
        if len(clean_series) < 2:
            clean_on_grid = [None for _ in grid]
        else:
            clean_on_grid = [interp_linear(clean_series, t) for t in grid]

        grid_no_data = sum(1 for x in clean_on_grid if x is None)
        grid_valid = len(grid) - grid_no_data

        raw_n = len(raw)
        raw_outliers = 0
        if len(clean_raw) == len(raw) and raw_n > 0:
            for (_, v_raw), (_, v_clean) in zip(raw, clean_raw):
                if v_raw is not None and v_clean is None:
                    raw_outliers += 1

        per_exp[k] = {
            "clean_on_grid": clean_on_grid,
            "stats": {
                "grid": len(grid),
                "raw_n": raw_n,
                "raw_outliers": raw_outliers,
                "grid_valid": grid_valid,
                "grid_no_data": grid_no_data,
                "iqr_mult": meta.get("iqr_mult", None),
            }
        }

        clean_by_exp[k] = clean_on_grid

    avg_vals = []
    for i in range(len(grid)):
        avg_vals.append(aggregate_median([clean_by_exp[k][i] for k in keys]))

    avg_smoothed = ewma(avg_vals, alpha=ewma_alpha)

    final_valid = sum(1 for x in avg_smoothed if x is not None)
    final_stats = {"grid": len(grid), "valid": final_valid, "none_total": len(grid) - final_valid}

    final_series = [(t, v) for t, v in zip(grid, avg_smoothed) if v is not None]

    debug = {
        "grid": grid,
        "per_exp": per_exp,
        "final": {"avg": avg_vals, "avg_smoothed": avg_smoothed, "stats": final_stats}
    }
    return final_series, debug


# 4) Источник данных: Эмуляция сим или Ардуино


class SerialReaderBase:
    def open(self, port, baud=9600):
        raise NotImplementedError

    def readline(self, timeout=0.2):
        raise NotImplementedError

    def close(self):
        raise NotImplementedError


class SerialReaderSim(SerialReaderBase):
    def __init__(self, seed=1):
        self.started = False
        self.rng = random.Random(seed)
        self.phase = 0.0
        self.t0 = 0.0

    def open(self, port, baud=9600):
        self.started = True
        self.phase = self.rng.uniform(0.0, 2.0 * math.pi)
        self.t0 = time.perf_counter()

    def readline(self, timeout=0.2):
        if not self.started:
            return None

        time.sleep(0.05)  # ~20 Hz

        t = time.perf_counter() - self.t0
        base = 10.0 + 1.2 * math.sin(2.0 * math.pi * 0.25 * t + self.phase)
        noise = self.rng.gauss(0.0, 0.05)

        if self.rng.random() < 0.02:
            spike = self.rng.choice([-1.0, 1.0]) * self.rng.uniform(2.0, 4.0)
        else:
            spike = 0.0

        val = base + noise + spike
        return f"{val:.6f}\n".encode("utf-8")

    def close(self):
        self.started = False


class SerialReaderPySerial(SerialReaderBase):
    def __init__(self):
        self.ser = None

    def open(self, port, baud=9600):
        try:
            import serial
        except Exception as e:
            raise RuntimeError("pyserial не установлен. Установи: pip install pyserial") from e

        self.ser = serial.Serial(port=port, baudrate=int(baud), timeout=0.2)
        time.sleep(1.5)
        try:
            self.ser.reset_input_buffer()
        except Exception:
            pass

    def readline(self, timeout=0.2):
        if self.ser is None:
            return None
        try:
            line = self.ser.readline()
            return line if line else None
        except Exception:
            return None

    def close(self):
        if self.ser is not None:
            try:
                self.ser.close()
            finally:
                self.ser = None


def make_reader(port_text):
    p = str(port_text).strip()
    if p.upper() == "SIM":
        return SerialReaderSim(seed=123)
    return SerialReaderPySerial()


# 5) Окно анализа


class PlotWindow(tk.Toplevel):
    def __init__(self, master, data_store):
        super().__init__(master)
        self.title("Анализ данных")
        self.geometry("980x620")
        self.minsize(880, 540)

        self.data_store = data_store

        self.points = []
        self.cached_series = []
        self.hover_items = []
        self._last_debug = None
        self._resize_after_id = None

        # --- hover state ---
        self._hover_visible = False
        self._hover_bbox = None
        self._hover_point_xy = None
        self._last_hover_key = None

        # --- motion throttle ---
        self._motion_pending = None
        self._motion_after_id = None
        self._motion_period_ms = 40  # 30–60 мс

        # --- hysteresis ---
        self._pick_r = 18
        self._release_r = 90
        self._pick_r2 = self._pick_r * self._pick_r
        self._release_r2 = self._release_r * self._release_r

        top = ttk.Frame(self)
        top.pack(fill="x", padx=10, pady=8)

        self.exp_vars = {}
        self.exp_frame = ttk.Frame(top)
        self.exp_frame.pack(side="left", fill="x", expand=True)

        self.show_clean_var = tk.BooleanVar(value=True)
        ttk.Checkbutton(
            top,
            text="Показать графики по экспериментам",
            variable=self.show_clean_var,
            command=self.redraw
        ).pack(side="right")

        params = ttk.Frame(self)
        params.pack(fill="x", padx=10, pady=(0, 8))

        self.dt_var = tk.DoubleVar(value=0.1)
        self.alpha_var = tk.DoubleVar(value=0.2)

        ttk.Label(params, text="dt (сек):").pack(side="left")
        ttk.Entry(params, textvariable=self.dt_var, width=7).pack(side="left", padx=(6, 12))

        ttk.Label(params, text="EWMA alpha:").pack(side="left")
        ttk.Entry(params, textvariable=self.alpha_var, width=6).pack(side="left", padx=(6, 12))

        ttk.Button(params, text="Пересчитать", command=self.redraw).pack(side="left", padx=12)
        ttk.Button(params, text="Сохранить результаты наблюдений", command=self.save_analysis_csv).pack(side="left",
                                                                                                        padx=6)

        self.stats_lbl = ttk.Label(self, text="", foreground="gray")
        self.stats_lbl.pack(fill="x", padx=10, pady=(0, 6))

        # highlightthickness=0 иногда уменьшает артефакты
        self.canvas = tk.Canvas(self, bg="white", highlightthickness=0)
        self.canvas.pack(fill="both", expand=True, padx=10, pady=(0, 10))

        self.canvas.bind("<Motion>", self.on_move)
        self.canvas.bind("<Leave>", self.on_leave)
        self.bind("<Configure>", self._on_resize)

        self._rebuild_exp_checkboxes()
        self.after(50, self.redraw)

    # ---------- exp UI ----------

    def _sorted_keys(self, keys):
        return sorted(keys, key=lambda x: int(x[1:]) if x.startswith("E") and x[1:].isdigit() else 10 ** 9)

    def _rebuild_exp_checkboxes(self):
        for w in self.exp_frame.winfo_children():
            w.destroy()

        keys = self._sorted_keys(self.data_store.keys())
        if not keys:
            ttk.Label(self.exp_frame, text="Нет экспериментов", foreground="gray").pack(side="left")
            return

        for k in keys:
            if k not in self.exp_vars:
                self.exp_vars[k] = tk.BooleanVar(value=True)
            ttk.Checkbutton(self.exp_frame, text=k, variable=self.exp_vars[k], command=self.redraw) \
                .pack(side="left", padx=(0, 10))

    def selected_keys(self):
        keys = [k for k, var in self.exp_vars.items() if var.get()]
        return self._sorted_keys(keys)

    # ---------- redraw ----------

    def _on_resize(self, event):
        if self._resize_after_id is not None:
            try:
                self.after_cancel(self._resize_after_id)
            except Exception:
                pass
        self._resize_after_id = self.after(120, self.redraw)

    def _format_stats_line(self, keys, debug):
        if not debug:
            return ""
        grid_n = len(debug.get("grid", []))
        per_exp = debug.get("per_exp", {})
        parts = []
        for k in keys:
            st = per_exp.get(k, {}).get("stats", {})
            parts.append(
                f"{k}: raw_n={st.get('raw_n', 0)} | raw_outliers={st.get('raw_outliers', 0)} | "
                f"grid_valid={st.get('grid_valid', 0)} | grid_no_data={st.get('grid_no_data', 0)}"
            )
        fst = debug.get("final", {}).get("stats", {})
        parts.append(f"FINAL: valid={fst.get('valid', 0)} (grid={fst.get('grid', grid_n)})")
        return " | ".join(parts)

    def redraw(self):
        self._rebuild_exp_checkboxes()

        self.canvas.delete("all")
        self.points = []
        self.cached_series = []
        self._hover_hide(full_reset=True)
        self._last_debug = None

        w = max(400, self.canvas.winfo_width())
        h = max(300, self.canvas.winfo_height())
        pad = 55

        self.canvas.create_line(pad, h - pad, w - pad, h - pad)
        self.canvas.create_line(pad, h - pad, pad, pad)
        self.canvas.create_text(w - pad, h - pad + 20, text="t, сек", anchor="ne")
        self.canvas.create_text(pad - 10, pad, text="v (FINAL)", anchor="ne")

        keys = self.selected_keys()
        if not keys:
            self.stats_lbl.config(text="Не выбран ни один эксперимент")
            self.canvas.create_text(w // 2, h // 2, text="Не выбран ни один эксперимент", fill="gray")
            return

        try:
            dt = float(self.dt_var.get())
            alpha = float(self.alpha_var.get())
            if dt <= 0:
                raise ValueError
            if alpha <= 0 or alpha >= 1:
                raise ValueError
        except Exception:
            self.stats_lbl.config(text="Некорректные параметры dt/alpha")
            self.canvas.create_text(w // 2, h // 2, text="Некорректные параметры dt/alpha", fill="gray")
            return

        final_series, debug = build_average_series_time_sync(self.data_store, keys, dt=dt, ewma_alpha=alpha)
        self._last_debug = {"keys": keys, "params": {"dt": dt, "alpha": alpha}, "debug": debug}

        if not final_series:
            self.stats_lbl.config(text="Недостаточно данных для построения")
            self.canvas.create_text(w // 2, h // 2, text="Недостаточно данных для построения", fill="gray")
            return

        self.stats_lbl.config(text=self._format_stats_line(keys, debug))

        grid = debug.get("grid", [])
        per_exp = debug.get("per_exp", {})

        exp_clean_series = {}
        if self.show_clean_var.get():
            for k in keys:
                arr = per_exp.get(k, {}).get("clean_on_grid", [])
                s_k = []
                for i, t_g in enumerate(grid):
                    if i < len(arr) and arr[i] is not None:
                        s_k.append((t_g, float(arr[i])))
                exp_clean_series[k] = s_k

        ts_fin = [t for t, _ in final_series]
        t_min, t_max = min(ts_fin), max(ts_fin)
        if t_max == t_min:
            t_max = t_min + 1e-9

        vs_fin = [v for _, v in final_series]
        v_min, v_max = min(vs_fin), max(vs_fin)
        if v_max == v_min:
            v_max = v_min + 1e-9

        def to_xy_final(t, v):
            x = pad + (t - t_min) / (t_max - t_min) * (w - 2 * pad)
            y = (h - pad) - (v - v_min) / (v_max - v_min) * (h - 2 * pad)
            return x, y

        clean_all = []
        for s_k in exp_clean_series.values():
            clean_all.extend(s_k)

        has_right_axis = bool(clean_all)

        if has_right_axis:
            vs_e = [v for _, v in clean_all]
            v_min_e, v_max_e = min(vs_e), max(vs_e)
            if v_max_e == v_min_e:
                v_max_e = v_min_e + 1e-9

            def to_xy_clean(t, v):
                x = pad + (t - t_min) / (t_max - t_min) * (w - 2 * pad)
                y = (h - pad) - (v - v_min_e) / (v_max_e - v_min_e) * (h - 2 * pad)
                return x, y

            self.canvas.create_line(w - pad, h - pad, w - pad, pad)
            self.canvas.create_text(w - pad + 10, pad, text=f"{v_max_e:.2f}", anchor="nw", fill="gray")
            self.canvas.create_text(w - pad + 10, h - pad, text=f"{v_min_e:.2f}", anchor="sw", fill="gray")
            self.canvas.create_text(w - pad + 16, pad + 18, text="v (per-exp cleaned)", anchor="nw", fill="gray")

        dash_styles = [(2, 2), (5, 2), (8, 2), (2, 4), (6, 4), (10, 3)]

        if self.show_clean_var.get() and exp_clean_series and has_right_axis:
            for idx, k in enumerate(keys):
                s_k = exp_clean_series.get(k, [])
                if len(s_k) < 2:
                    continue
                coords = [to_xy_clean(t, v) for t, v in s_k]
                dash = dash_styles[idx % len(dash_styles)]
                for i in range(len(coords) - 1):
                    x0, y0 = coords[i]
                    x1, y1 = coords[i + 1]
                    self.canvas.create_line(x0, y0, x1, y1, width=1, dash=dash, fill="blue")
                self.canvas.create_text(pad + 10, pad + 20 + 14 * idx, text=f"{k} cleaned", anchor="nw", fill="gray")

        final_coords = [to_xy_final(t, v) for t, v in final_series]
        for i in range(len(final_coords) - 1):
            x0, y0 = final_coords[i]
            x1, y1 = final_coords[i + 1]
            self.canvas.create_line(x0, y0, x1, y1, width=3, fill="red")

        self.cached_series = final_series
        self.points = [(x, y, t, v) for (t, v), (x, y) in zip(final_series, final_coords)]

        self.canvas.create_text(pad, h - pad + 20, text=f"{t_min:.2f}", anchor="nw", fill="gray")
        self.canvas.create_text(w - pad, h - pad + 20, text=f"{t_max:.2f}", anchor="ne", fill="gray")
        self.canvas.create_text(pad - 10, h - pad, text=f"{v_min:.2f}", anchor="ne", fill="gray")
        self.canvas.create_text(pad - 10, pad, text=f"{v_max:.2f}", anchor="ne", fill="gray")

        self.canvas.create_text(w // 2, 20, text="interp(dt) → median(clean) → EWMA (IQR only at recording)",
                                anchor="n")

    # ---------- hover drawing helpers ----------

    def _hover_hide(self, full_reset=False):
        for item_id in self.hover_items:
            try:
                self.canvas.delete(item_id)
            except Exception:
                pass
        self.hover_items = []
        self._hover_bbox = None
        self._hover_visible = False
        self._hover_point_xy = None
        if full_reset:
            self._last_hover_key = None

    def _hover_show_update(self, px, py, t, v, ex, ey):
        # Перерисовываем tooltip и маркер 1 раз на смену точки
        self._hover_hide()

        # --- маркер на точке ---
        r = 4
        self.hover_items.append(
            self.canvas.create_oval(px - r, py - r, px + r, py + r, width=2, tags=("hover",))
        )

        # --- tooltip рядом с курсором ---
        text = f"t = {t:.3f} сек\nv = {v:.6g}"

        W = 180
        H = 60
        PAD = 12
        cx = ex + PAD
        cy = ey + PAD

        cw = self.canvas.winfo_width()
        ch = self.canvas.winfo_height()

        if cx + W + 8 > cw:
            cx = ex - PAD - W

        if cy + H + 8 > ch:
            cy = ey - PAD - H

        cx = max(8, min(cx, cw - W - 8))
        cy = max(8, min(cy, ch - H - 8))

        x0, y0 = cx, cy
        x1, y1 = x0 + W, y0 + H

        self.hover_items.append(
            self.canvas.create_rectangle(x0, y0, x1, y1, fill="white", outline="black", tags=("hover",))
        )
        self.hover_items.append(
            self.canvas.create_text(x0 + 8, y0 + 8, text=text, anchor="nw", tags=("hover",))
        )

        self._hover_bbox = (x0, y0, x1, y1)
        self._hover_visible = True
        self._hover_point_xy = (px, py)

        self.canvas.tag_raise("hover")

    def on_move(self, event):

        self._motion_pending = (event.x, event.y)

        if self._motion_after_id is None:
            self._motion_after_id = self.after(self._motion_period_ms, self._process_motion)

    def _process_motion(self):
        self._motion_after_id = None
        if self._motion_pending is None or not self.points:
            return

        ex, ey = self._motion_pending
        self._motion_pending = None

        if self._hover_bbox is not None:
            x0, y0, x1, y1 = self._hover_bbox
            PAD = 8
            if (x0 - PAD) <= ex <= (x1 + PAD) and (y0 - PAD) <= ey <= (y1 + PAD):
                return

        current = self.canvas.find_withtag("current")
        if current:
            tags = self.canvas.gettags(current[0])
            if "hover" in tags:
                return

        best_i = None
        best_d2 = 10 ** 18
        best = None
        for i, (x, y, t, v) in enumerate(self.points):
            d2 = (x - ex) ** 2 + (y - ey) ** 2
            if d2 < best_d2:
                best_d2 = d2
                best_i = i
                best = (x, y, t, v)

        if best is None:
            if self._hover_visible:
                self._hover_hide()
            return

        px, py, t, v = best

        if self._hover_visible and self._hover_point_xy is not None:
            ox, oy = self._hover_point_xy
            d2_from_old = (ox - ex) ** 2 + (oy - ey) ** 2
            if d2_from_old <= self._release_r2:

                if best_i != self._last_hover_key and best_d2 < 0.5 * d2_from_old:
                    self._last_hover_key = best_i
                    self._hover_show_update(px, py, t, v, ex, ey)
                else:

                    pass
                return
            else:

                self._hover_hide()

        if best_d2 > self._pick_r2:
            return

        if self._last_hover_key == best_i and self._hover_visible:
            return

        self._last_hover_key = best_i
        self._hover_show_update(px, py, t, v, ex, ey)

    def on_leave(self, event):

        self._hover_hide(full_reset=False)

    # ---------- save analysis ----------

    def save_analysis_csv(self):
        if not self._last_debug or not self._last_debug.get("debug"):
            messagebox.showwarning("Нет анализа", "Сначала нажми «Пересчитать», чтобы получить анализ.")
            return

        path = filedialog.asksaveasfilename(
            defaultextension=".csv",
            filetypes=[("CSV", "*.csv"), ("Все файлы", "*.*")]
        )
        if not path:
            return

        payload = self._last_debug
        keys = payload["keys"]
        debug = payload["debug"]

        try:
            grid = debug.get("grid", [])
            per_exp = debug.get("per_exp", {})
            final_sm = debug.get("final", {}).get("avg_smoothed", [])

            cols = ["t"] + [f"{k}_clean_on_grid" for k in keys] + ["FINAL_avg_smoothed"]

            with open(path, "w", encoding="utf-8", newline="") as f:
                wri = csv.writer(f, delimiter=";")
                wri.writerow(cols)

                for i, t in enumerate(grid):
                    row = [f"{float(t):.10f}"]
                    for k in keys:
                        cleang = per_exp.get(k, {}).get("clean_on_grid", [])
                        cv = cleang[i] if i < len(cleang) else None
                        row.append("" if cv is None else f"{float(cv):.10g}")

                    fv = final_sm[i] if i < len(final_sm) else None
                    row.append("" if fv is None else f"{float(fv):.10g}")
                    wri.writerow(row)

            messagebox.showinfo("Сохранено", f"Анализ сохранён:\n{path}")
        except Exception as e:
            messagebox.showerror("Ошибка", f"Не удалось сохранить анализ: {e}")


# 6) Главное окно: запись данных


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("Arduino Logger (Python3, Tkinter + pyserial)")
        self.geometry("900x520")
        self.minsize(800, 460)

        self.port_var = tk.StringVar(value="SIM")
        self.baud_var = tk.IntVar(value=9600)
        self.n_var = tk.IntVar(value=70)

        self.iqr_mult_var = tk.DoubleVar(value=1.5)

        self.stop_after_e3 = True

        self.reader = None
        self.running = False
        self.stop_evt = threading.Event()
        self.ui_queue = queue.Queue()
        self.worker = None

        self.store = {}

        self.exp_index = 1
        self.exp_start_ts = 0.0
        self.exp_point_count = 0

        self.plot_windows = []

        self._build_ui()
        self.after(50, self._poll_queue)

    def _build_ui(self):
        top = ttk.Frame(self)
        top.pack(fill="x", padx=10, pady=10)

        ttk.Label(top, text="Скорость:").pack(side="left")
        ttk.Entry(top, textvariable=self.baud_var, width=8).pack(side="left", padx=(6, 12))

        ttk.Label(top, text="N (точек/эксп):").pack(side="left")
        ttk.Entry(top, textvariable=self.n_var, width=8).pack(side="left", padx=(6, 12))

        ttk.Label(top, text="IQR mult:").pack(side="left", padx=(12, 0))
        ttk.Entry(top, textvariable=self.iqr_mult_var, width=6).pack(side="left", padx=(6, 12))

        ttk.Label(top, text="Порт:").pack(side="left")
        ttk.Entry(top, textvariable=self.port_var, width=12).pack(side="left", padx=(6, 12))

        btns = ttk.Frame(self)
        btns.pack(fill="x", padx=10)

        ttk.Button(btns, text="Начать", command=self.start).pack(side="left", padx=5)
        ttk.Button(btns, text="Закончить", command=self.stop).pack(side="left", padx=5)
        ttk.Button(btns, text="Сохранить", command=self.save_raw_iqr_csv).pack(side="left",
                                                                               padx=5)
        ttk.Button(btns, text="Анализировать", command=self.analyze).pack(side="left", padx=5)
        ttk.Button(btns, text="Закрыть", command=self.on_close).pack(side="right", padx=5)

        mid = ttk.Frame(self)
        mid.pack(fill="both", expand=True, padx=10, pady=10)

        left = ttk.Frame(mid)
        left.pack(side="left", fill="both", expand=True)

        ttk.Label(left, text="Текущий эксперимент:").pack(anchor="w")
        self.exp_lbl = ttk.Label(left, text="—", font=("TkDefaultFont", 12))
        self.exp_lbl.pack(anchor="w", pady=(0, 6))

        ttk.Label(left, text="Последнее значение:").pack(anchor="w")
        self.last_lbl = ttk.Label(left, text="—", font=("TkDefaultFont", 16))
        self.last_lbl.pack(anchor="w", pady=(0, 10))

        ttk.Label(left, text="Лог:").pack(anchor="w")
        self.log = tk.Text(left, height=14)
        self.log.pack(fill="both", expand=True)

        right = ttk.Frame(mid)
        right.pack(side="left", fill="y", padx=(10, 0))

        ttk.Label(right, text="Эксперименты (кол-во точек):").pack(anchor="w")
        self.exp_list = tk.Listbox(right, height=12, width=26)
        self.exp_list.pack(anchor="w", pady=(6, 10), fill="y")

        self.protocol("WM_DELETE_WINDOW", self.on_close)
        self._refresh_exp_ui()

    def _log(self, msg):
        ts = time.strftime("%H:%M:%S")
        self.log.insert("end", f"[{ts}] {msg}\n")
        self.log.see("end")

    def _safe_get_n(self):
        try:
            n = int(self.n_var.get())
            if n < 1:
                raise ValueError
            return n
        except Exception:
            return 50

    def _safe_iqr_params(self):
        try:
            mult = float(self.iqr_mult_var.get())
            if mult <= 0:
                raise ValueError
            return mult
        except Exception:
            return 1.5

    def _current_exp_key(self):
        return f"E{self.exp_index}"

    def _sorted_keys(self, keys):
        return sorted(keys, key=lambda x: int(x[1:]) if x.startswith("E") and x[1:].isdigit() else 10 ** 9)

    def _refresh_exp_ui(self):
        n = self._safe_get_n()
        self.exp_lbl.config(text=f"{self._current_exp_key()}  (точек: {self.exp_point_count}/{n})")

        self.exp_list.delete(0, "end")
        keys = self._sorted_keys(self.store.keys())
        for k in keys:
            self.exp_list.insert("end", f"{k}: {len(self.store[k].get('raw', []))}")

    def _finalize_experiment_clean(self, exp_key):
        if exp_key not in self.store:
            return

        raw = self.store[exp_key].get("raw", [])
        if not raw:
            self.store[exp_key]["clean_raw"] = []
            return

        mult = self._safe_iqr_params()
        raw_t = [t for t, _ in raw]
        raw_v = [v for _, v in raw]

        raw_v_clean = iqr_filter(raw_v, multiplier=mult)

        clean_raw = [(t, vc) for t, vc in zip(raw_t, raw_v_clean)]
        self.store[exp_key]["clean_raw"] = clean_raw
        self.store[exp_key]["meta"] = {"iqr_mult": mult}

        outl = sum(1 for v0, v1 in zip(raw_v, raw_v_clean) if (v0 is not None and v1 is None))
        self._log(f"{exp_key}: outliers={outl}/{len(raw_v)}")

    def start(self):
        if self.running:
            return

        port = self.port_var.get().strip()
        try:
            baud = int(self.baud_var.get())
        except Exception:
            messagebox.showerror("Ошибка", "Некорректная скорость")
            return

        n = self._safe_get_n()
        if n < 1:
            messagebox.showerror("Ошибка", "N должен быть >= 1")
            return

        try:
            self.reader = make_reader(port)
            self.reader.open(port, baud=baud)
        except Exception as e:
            self.reader = None
            messagebox.showerror("Ошибка", f"Не удалось открыть порт/источник:\n{e}")
            return

        self.running = True
        self.stop_evt.clear()

        if not self.store:
            self.exp_index = 1
        else:
            nums = []
            for k in self.store.keys():
                if k.startswith("E") and k[1:].isdigit():
                    nums.append(int(k[1:]))
            self.exp_index = (max(nums) + 1) if nums else 1

        self.exp_point_count = 0
        self.exp_start_ts = time.perf_counter()

        exp_key = self._current_exp_key()
        self.store[exp_key] = {"raw": [], "clean_raw": [], "meta": {}}

        self._log(f"Инициализация: порт={port}, baud={baud}, N={n}. Номер эксперимента: {exp_key}")
        self._refresh_exp_ui()

        self.worker = threading.Thread(target=self._worker_loop, daemon=True)
        self.worker.start()

    def stop(self):
        if not self.running:
            return

        self._log("Все эксперименты закончены")
        self.running = False
        self.stop_evt.set()

        try:
            if self.reader:
                self.reader.close()
        except Exception:
            pass
        self.reader = None

        t_end = time.time() + 1.0
        while time.time() < t_end:
            if not self.worker or not self.worker.is_alive():
                break
            try:
                self.update()
            except Exception:
                break
            time.sleep(0.05)

        for w in list(self.plot_windows):
            try:
                if w.winfo_exists():
                    w.redraw()
            except Exception:
                pass

        self._refresh_exp_ui()

    def _worker_loop(self):
        rdr = self.reader
        if not rdr:
            return

        try:
            while not self.stop_evt.is_set():
                raw = rdr.readline(timeout=0.2)
                if not raw:
                    continue

                try:
                    s = raw.decode("utf-8", errors="ignore").strip()
                    if not s:
                        continue
                    v = float(s.replace(",", "."))
                except Exception:
                    self.ui_queue.put(("log", f"Некорректная строка: {raw!r}"))
                    continue

                t = time.perf_counter() - self.exp_start_ts

                exp_key = self._current_exp_key()
                if exp_key not in self.store:
                    self.store[exp_key] = {"raw": [], "clean_raw": [], "meta": {}}

                self.store[exp_key]["raw"].append((t, v))
                self.exp_point_count += 1

                self.ui_queue.put(("value", exp_key, t, v, self.exp_point_count))

                n = self._safe_get_n()
                if self.exp_point_count >= n:
                    self.ui_queue.put(("finalize", exp_key))

                    if self.stop_after_e3 and exp_key == "E3":
                        self.ui_queue.put(("log", f"{exp_key} окончен: собрано {n} точек. Остановка."))
                        self.ui_queue.put(("auto_stop",))
                        break

                    self.ui_queue.put(("log", f"{exp_key} окончен: собрано {n} точек."))

                    self.exp_index += 1
                    self.exp_point_count = 0
                    self.exp_start_ts = time.perf_counter()

                    next_key = self._current_exp_key()
                    self.store[next_key] = {"raw": [], "clean_raw": [], "meta": {}}
                    self.ui_queue.put(("new_exp", next_key))

        except Exception as e:
            self.ui_queue.put(("log", f"Ошибка в потоке чтения: {e}"))

    def _poll_queue(self):
        try:
            while True:
                item = self.ui_queue.get_nowait()
                if not item:
                    continue

                typ = item[0]
                if typ == "log":
                    self._log(item[1])
                    self._refresh_exp_ui()

                elif typ == "new_exp":
                    self._refresh_exp_ui()

                elif typ == "finalize":
                    _, exp_key = item
                    self._finalize_experiment_clean(exp_key)
                    self._refresh_exp_ui()

                elif typ == "value":
                    _, exp_key, t, v, cnt = item
                    self.last_lbl.config(text=f"{v:.6g}   (t={t:.2f} сек, {exp_key})")
                    self._refresh_exp_ui()

                elif typ == "auto_stop":
                    self.after(0, self.stop)

        except queue.Empty:
            pass

        self.after(50, self._poll_queue)

    def save_raw_iqr_csv(self):
        if not self.store:
            messagebox.showwarning("Нет данных", "Сначала запиши данные.")
            return

        for k in self._sorted_keys(self.store.keys()):
            raw = self.store[k].get("raw", [])
            clean_raw = self.store[k].get("clean_raw", [])
            if raw and (not clean_raw or len(clean_raw) != len(raw)):
                self._finalize_experiment_clean(k)

        path = filedialog.asksaveasfilename(
            defaultextension=".csv",
            filetypes=[("CSV", "*.csv"), ("Все файлы", "*.*")]
        )
        if not path:
            return

        try:
            with open(path, "w", encoding="utf-8", newline="") as f:
                wri = csv.writer(f, delimiter=";")
                wri.writerow(["exp", "idx", "t", "v_raw", "v_iqr_clean"])

                for exp in self._sorted_keys(self.store.keys()):
                    raw = self.store[exp].get("raw", [])
                    clean_raw = self.store[exp].get("clean_raw", [])

                    if len(clean_raw) != len(raw):
                        self._finalize_experiment_clean(exp)
                        clean_raw = self.store[exp].get("clean_raw", [])

                    for i, ((t, v), (_, vc)) in enumerate(zip(raw, clean_raw)):
                        wri.writerow([
                            exp,
                            i,
                            f"{float(t):.10f}",
                            f"{float(v):.10g}",
                            "" if vc is None else f"{float(vc):.10g}",
                        ])

            self._log(f"Результаты наблюдений сохранены: {path}")
        except Exception as e:
            messagebox.showerror("Ошибка", f"Не удалось сохранить CSV: {e}")

    def analyze(self):
        if not self.store:
            messagebox.showwarning("Нет данных", "Сначала запиши данные.")
            return
        w = PlotWindow(self, self.store)
        self.plot_windows.append(w)

        def _forget():
            try:
                self.plot_windows.remove(w)
            except ValueError:
                pass

        w.bind("<Destroy>", lambda e: _forget(), add="+")

    def on_close(self):
        try:
            self.stop()
        except Exception:
            pass
        try:
            self.destroy()
        except Exception:
            pass


if __name__ == "__main__":
    app = App()
    app.mainloop()