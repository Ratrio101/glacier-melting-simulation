#!/usr/bin/env python3
"""
glacier_gui.py — интерфейс программы моделирования таяния ледника.
Запуск: python glacier_gui.py
"""

import os
import sys
import threading
import datetime as dt
import tkinter as tk
from tkinter import ttk, filedialog, messagebox, scrolledtext
from pathlib import Path

# Импорт основного модуля моделирования
try:
    import glacier_model as gm
except ImportError:
    # Если запускают без основного файла — подсказка
    import tkinter.messagebox as mb
    root_tmp = tk.Tk()
    root_tmp.withdraw()
    mb.showerror("Ошибка", "Не найден файл glacier_model.py рядом с glacier_gui.py")
    root_tmp.destroy()
    sys.exit(1)

# Вспомогательный виджет: строка «Метка + Поле + Кнопка Обзор»
class FileRow(ttk.Frame):
    def __init__(self, parent, label_text, default_value="",
                 filetypes=None, is_dir=False):
        super().__init__(parent)
        self.filetypes = filetypes or [("Все файлы", "*.*")]
        self.is_dir = is_dir

        ttk.Label(self, text=label_text, width=22, anchor="w").pack(side="left")

        self.var = tk.StringVar(value=default_value)
        self.entry = ttk.Entry(self, textvariable=self.var, width=52)
        self.entry.pack(side="left", padx=(4, 4))

        btn_text = "📁" if is_dir else "…"
        ttk.Button(self, text=btn_text, width=4,
                   command=self._browse).pack(side="left")

    def _browse(self):
        if self.is_dir:
            path = filedialog.askdirectory()
        else:
            path = filedialog.askopenfilename(filetypes=self.filetypes)
        if path:
            self.var.set(path)


# Главное окно
class GlacierApp:
    def __init__(self, root: tk.Tk):
        self.root = root
        self.root.title("Модель таяния ледника — v1.0")
        self.root.geometry("820x780")
        self.root.resizable(True, True)
        self.root.minsize(750, 700)

        # Скрипт лежит в определённой папке — пути по умолчанию оттуда
        self.script_dir = str(Path(__file__).resolve().parent)

        self._build_ui()

    # ──────────────────── UI ────────────────────
    def _build_ui(self):
        # Главный фрейм с отступами
        main = ttk.Frame(self.root, padding=10)
        main.pack(fill="both", expand=True)

        # ===== Секция 1: Входные файлы =====
        sec1 = ttk.LabelFrame(main, text=" Входные файлы ледника ", padding=8)
        sec1.pack(fill="x", pady=(0, 6))

        tif_ft = [("GeoTIFF", "*.tif *.tiff"), ("Все файлы", "*.*")]
        shp_ft = [("Shapefile", "*.shp"), ("Все файлы", "*.*")]

        self.f_dem      = FileRow(sec1, "dem_tif (DEM.tif)",
                                  os.path.join(self.script_dir, "DEM.tif"), tif_ft)
        self.f_elev     = FileRow(sec1, "elevation_tif",
                                  os.path.join(self.script_dir, "elevation.tif"), tif_ft)
        self.f_slope    = FileRow(sec1, "slope_tif",
                                  os.path.join(self.script_dir, "slope.tif"), tif_ft)
        self.f_aspect   = FileRow(sec1, "aspect_tif",
                                  os.path.join(self.script_dir, "aspect.tif"), tif_ft)
        self.f_glacier  = FileRow(sec1, "glacier_shp",
                                  os.path.join(self.script_dir, "glacier.shp"), shp_ft)

        for row in [self.f_dem, self.f_elev, self.f_slope,
                    self.f_aspect, self.f_glacier]:
            row.pack(fill="x", pady=2)

        # ===== Секция 2: Метеоданные =====
        sec2 = ttk.LabelFrame(main, text=" Метеоданные ", padding=8)
        sec2.pack(fill="x", pady=(0, 6))

        xls_ft = [("Excel", "*.xlsx *.xls"), ("Все файлы", "*.*")]
        self.f_excel = FileRow(sec2, "Test_model.xlsx",
                               os.path.join(self.script_dir, "Test_model.xlsx"), xls_ft)
        self.f_excel.pack(fill="x", pady=2)

        # ===== Секция 3: Пути и настройки =====
        sec3 = ttk.LabelFrame(main, text=" Пути и настройки ", padding=8)
        sec3.pack(fill="x", pady=(0, 6))

        self.f_grass = FileRow(sec3, "GRASS GIS (GISBASE)",
                               r"C:\GRASS", is_dir=True)
        self.f_grass.pack(fill="x", pady=2)

        self.f_grassdb = FileRow(sec3, "GRASS DB (grassdata)",
                                 r"C:\GRASS\grassdata", is_dir=True)
        self.f_grassdb.pack(fill="x", pady=2)

        row_loc = ttk.Frame(sec3)
        row_loc.pack(fill="x", pady=2)
        ttk.Label(row_loc, text="LOCATION", width=22, anchor="w").pack(side="left")
        self.var_location = tk.StringVar(value="glacier_TEST")
        ttk.Entry(row_loc, textvariable=self.var_location, width=24).pack(side="left", padx=(4, 12))
        ttk.Label(row_loc, text="MAPSET", width=10, anchor="w").pack(side="left")
        self.var_mapset = tk.StringVar(value="PERMANENT")
        ttk.Entry(row_loc, textvariable=self.var_mapset, width=20).pack(side="left", padx=(4, 0))

        self.f_outdir = FileRow(sec3, "output_dir (выход)",
                                os.path.join(self.script_dir, "output_model"), is_dir=True)
        self.f_outdir.pack(fill="x", pady=2)

        # ===== Секция 4: Период моделирования =====
        sec4 = ttk.LabelFrame(main, text=" Период моделирования ", padding=8)
        sec4.pack(fill="x", pady=(0, 6))

        row_p = ttk.Frame(sec4)
        row_p.pack(fill="x", pady=2)

        ttk.Label(row_p, text="period_start", width=22, anchor="w").pack(side="left")
        self.var_start = tk.StringVar(value="2019-07-07T00:00:00")
        ttk.Entry(row_p, textvariable=self.var_start, width=24).pack(side="left", padx=(4, 16))

        ttk.Label(row_p, text="period_end", width=14, anchor="w").pack(side="left")
        self.var_end = tk.StringVar(value="2019-08-31T23:30:00")
        ttk.Entry(row_p, textvariable=self.var_end, width=24).pack(side="left", padx=(4, 0))

        row_step = ttk.Frame(sec4)
        row_step.pack(fill="x", pady=2)
        ttk.Label(row_step, text="Шаг (мин)", width=22, anchor="w").pack(side="left")
        self.var_step = tk.StringVar(value="30")
        ttk.Entry(row_step, textvariable=self.var_step, width=8).pack(side="left", padx=(4, 0))

        # ===== Кнопка запуска =====
        btn_frame = ttk.Frame(main)
        btn_frame.pack(fill="x", pady=8)

        self.btn_run = ttk.Button(btn_frame, text="▶  Запустить модель",
                                  command=self._on_run)
        self.btn_run.pack(side="left")

        self.btn_stop = ttk.Button(btn_frame, text="⏹ Стоп",
                                   command=self._on_stop, state="disabled")
        self.btn_stop.pack(side="left", padx=(8, 0))

        self.progress = ttk.Progressbar(btn_frame, mode="indeterminate", length=200)
        self.progress.pack(side="left", padx=(16, 0))

        # ===== Лог =====
        sec_log = ttk.LabelFrame(main, text=" Лог ", padding=4)
        sec_log.pack(fill="both", expand=True)

        self.log_text = scrolledtext.ScrolledText(sec_log, height=14,
                                                  font=("Consolas", 9),
                                                  state="disabled", wrap="word")
        self.log_text.pack(fill="both", expand=True)

        # Флаг остановки
        self._stop_flag = threading.Event()

    # ──────────────────── Логирование ────────────────────
    def log(self, msg: str):
        """Потокобезопасная запись в лог."""
        def _append():
            self.log_text.configure(state="normal")
            self.log_text.insert("end", msg + "\n")
            self.log_text.see("end")
            self.log_text.configure(state="disabled")
        self.root.after(0, _append)

    # ──────────────────── Сбор CONFIG ────────────────────
    def _build_config(self) -> dict:
        """Собирает словарь CONFIG из полей формы."""
        cfg = dict(gm.CONFIG)  # базовые значения из модуля

        cfg["dem_tif"]       = self.f_dem.var.get().strip()
        cfg["elevation_tif"] = self.f_elev.var.get().strip()
        cfg["slope_tif"]     = self.f_slope.var.get().strip()
        cfg["aspect_tif"]    = self.f_aspect.var.get().strip()
        cfg["glacier_shp"]   = self.f_glacier.var.get().strip()
        cfg["output_dir"]    = self.f_outdir.var.get().strip()
        cfg["period_start"]  = self.var_start.get().strip()
        cfg["period_end"]    = self.var_end.get().strip()
        cfg["time_step_minutes"] = int(self.var_step.get().strip() or 30)

        return cfg

    # ──────────────────── Валидация ────────────────────
    def _validate(self, cfg) -> bool:
        errors = []

        required_files = [
            ("DEM.tif",       cfg["dem_tif"]),
            ("elevation.tif", cfg["elevation_tif"]),
            ("slope.tif",     cfg["slope_tif"]),
            ("aspect.tif",    cfg["aspect_tif"]),
            ("glacier.shp",   cfg["glacier_shp"]),
            ("Test_model.xlsx", self.f_excel.var.get().strip()),
        ]
        for name, path in required_files:
            if not os.path.isfile(path):
                errors.append(f"Файл не найден: {name}\n  → {path}")

        grass_base = self.f_grass.var.get().strip()
        if not os.path.isdir(grass_base):
            errors.append(f"GRASS GIS не найден:\n  → {grass_base}")

        # Даты
        fmt = "%Y-%m-%dT%H:%M:%S"
        try:
            dt.datetime.strptime(cfg["period_start"], fmt)
        except ValueError:
            errors.append(f"Неверный формат period_start: {cfg['period_start']}\n  Пример: 2019-07-07T00:00:00")
        try:
            dt.datetime.strptime(cfg["period_end"], fmt)
        except ValueError:
            errors.append(f"Неверный формат period_end: {cfg['period_end']}\n  Пример: 2019-08-31T23:30:00")

        if errors:
            messagebox.showerror("Проверка входных данных",
                                 "\n".join(errors))
            return False
        return True

    # ──────────────────── Запуск ────────────────────
    def _on_run(self):
        cfg = self._build_config()

        if not self._validate(cfg):
            return

        # Обновляем глобальные переменные модуля
        gm.GRASS_DB   = self.f_grassdb.var.get().strip()
        gm.LOCATION   = self.var_location.get().strip()
        gm.MAPSET     = self.var_mapset.get().strip()
        grass_base    = self.f_grass.var.get().strip()

        # Перенастраиваем пути GRASS в модуле
        gm.grass_base = grass_base
        os.environ['GISBASE'] = grass_base

        self.btn_run.config(state="disabled")
        self.btn_stop.config(state="normal")
        self.progress.start(12)
        self._stop_flag.clear()

        self.log("=" * 56)
        self.log(f"Запуск: {dt.datetime.now():%Y-%m-%d %H:%M:%S}")
        self.log(f"Период: {cfg['period_start']}  →  {cfg['period_end']}")
        self.log(f"Шаг: {cfg['time_step_minutes']} мин")
        self.log("=" * 56)

        # Запуск в отдельном потоке, чтобы GUI не зависал
        t = threading.Thread(target=self._worker, args=(cfg, grass_base),
                             daemon=True)
        t.start()

    def _worker(self, cfg, grass_base):
        """Выполняется в фоновом потоке."""
        try:
            # Перенаправляем print → в лог
            import io, contextlib

            class LogRedirector(io.TextIOBase):
                def __init__(self, app):
                    self.app = app
                    self._buf = ""
                def write(self, s):
                    self._buf += s
                    while "\n" in self._buf:
                        line, self._buf = self._buf.split("\n", 1)
                        self.app.log(line)
                def flush(self):
                    if self._buf:
                        self.app.log(self._buf)
                        self._buf = ""

            redirector = LogRedirector(self)

            with contextlib.redirect_stdout(redirector), \
                 contextlib.redirect_stderr(redirector):
                gm.run_glacier_model(cfg)

            self.root.after(0, lambda: messagebox.showinfo(
                "Готово",
                f"Расчёт завершён!\nРезультаты в:\n{cfg['output_dir']}"))

        except Exception as exc:
            self.log(f"\n✗ ОШИБКА: {exc}")
            import traceback
            self.log(traceback.format_exc())
            self.root.after(0, lambda: messagebox.showerror("Ошибка", str(exc)))

        finally:
            self.root.after(0, self._run_finished)

    def _run_finished(self):
        self.progress.stop()
        self.btn_run.config(state="normal")
        self.btn_stop.config(state="disabled")
        self.log(f"Завершено: {dt.datetime.now():%Y-%m-%d %H:%M:%S}\n")

    def _on_stop(self):
        self._stop_flag.set()
        self.log("⚠ Остановка запрошена пользователем…")


# ──────────────────────────────────────────────
# Точка входа
# ──────────────────────────────────────────────
if __name__ == "__main__":
    root = tk.Tk()

    # Иконка и стиль (по желанию)
    try:
        style = ttk.Style(root)
        style.theme_use("clam")  # чуть приятнее дефолтного
    except Exception:
        pass

    app = GlacierApp(root)
    root.mainloop()