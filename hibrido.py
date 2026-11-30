"""
Mini Proyecto - Unidad III (E-CAR-3): Analisis Hibrido de Transacciones
Nivel Macro : Orquestador -> 3 "nodos" (procesos, paso de mensajes via mp.Pool)  [Scatter / Map / Reduce]
Nivel Micro : cada nodo -> N hilos (memoria compartida) sincronizados con Lock

Escenarios del benchmark:
  1. Secuencial puro (for)
  2. Distribuido basico (3 procesos, sin hilos)
  3. Hibrido (3 procesos x 4 hilos + Lock)
  3b. Hibrido-numpy (hilos que liberan el GIL; ver README)
Uso:  python hibrido.py [--repeticiones 5] [--hilos 4] [--nodos 3] [--ciclos 500000]
"""
import argparse, json, multiprocessing as mp, os, statistics, threading, time

UMBRAL = 500                      # > 500 se considera fraudulenta y se descarta
PATRON = [100, 600, 250, 800, 50, 450, 900]


def dividir(datos, n):
    """Parte 'datos' en n trozos contiguos SIN perder el residuo (len % n)."""
    q, r = divmod(len(datos), n)
    trozos, ini = [], 0
    for i in range(n):
        fin = ini + q + (1 if i < r else 0)
        trozos.append(datos[ini:fin])
        ini = fin
    return trozos


# ---------------- Escenario 1: secuencial ----------------
def secuencial(datos):
    total = 0
    for v in datos:
        if v <= UMBRAL:
            total += v
    return total


# ---------------- Escenario 2: nodo sin hilos ----------------
def nodo_simple(fragmento):
    return sum(v for v in fragmento if v <= UMBRAL)


# ---------------- Escenario 3: NIVEL MICRO (hilos + Lock) ----------------
NUM_HILOS = 4

def nodo_hibrido(fragmento):
    subtotal = 0
    lock = threading.Lock()

    def trabajador(sub):
        nonlocal subtotal
        suma = sum(v for v in sub if v <= UMBRAL)   # trabajo fuera de la region critica
        with lock:                                  # region critica minima (1 suma por hilo)
            subtotal += suma

    hilos = [threading.Thread(target=trabajador, args=(s,))
             for s in dividir(fragmento, NUM_HILOS)]
    for h in hilos: h.start()
    for h in hilos: h.join()
    return subtotal


# ---------------- Escenario 3b: hilos + numpy (libera el GIL) ----------------
def nodo_hibrido_numpy(fragmento):
    import numpy as np
    arr = np.asarray(fragmento, dtype=np.int64)
    subtotal = 0
    lock = threading.Lock()

    def trabajador(sub):
        nonlocal subtotal
        suma = int(sub[sub <= UMBRAL].sum())        # operaciones de numpy sueltan el GIL
        with lock:
            subtotal += suma

    hilos = [threading.Thread(target=trabajador, args=(s,))
             for s in dividir(arr, NUM_HILOS)]
    for h in hilos: h.start()
    for h in hilos: h.join()
    return subtotal


# ---------------- NIVEL MACRO: Orquestador ----------------
def orquestar(datos, funcion_nodo, n_nodos):
    lotes = dividir(datos, n_nodos)                       # 1. SCATTER
    with mp.Pool(processes=n_nodos) as cluster:           # 2. MAP (paso de mensajes)
        subtotales = cluster.map(funcion_nodo, lotes)
    return sum(subtotales), subtotales                    # 3. REDUCE


def medir(f, repeticiones):
    tiempos, resultado = [], None
    for _ in range(repeticiones):
        t0 = time.perf_counter()
        resultado = f()
        tiempos.append(time.perf_counter() - t0)
    return statistics.median(tiempos), tiempos, resultado


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeticiones", type=int, default=5)
    ap.add_argument("--hilos", type=int, default=4)
    ap.add_argument("--nodos", type=int, default=3)
    ap.add_argument("--ciclos", type=int, default=500_000)
    ap.add_argument("--salida", default="resultados.json")
    a = ap.parse_args()
    NUM_HILOS = a.hilos

    dataset = PATRON * a.ciclos
    esperado = sum(v for v in PATRON if v <= UMBRAL) * a.ciclos   # verdad matematica
    print(f"Dataset: {len(dataset):,} transacciones | CPUs visibles: {os.cpu_count()}")
    print(f"Suma esperada (formula cerrada): {esperado:,}\n")

    escenarios = [
        ("1. Secuencial (for)",              lambda: (secuencial(dataset), None)),
        (f"2. Distribuido ({a.nodos} procesos)", lambda: orquestar(dataset, nodo_simple, a.nodos)),
        (f"3. Hibrido ({a.nodos} procesos x {a.hilos} hilos + Lock)",
                                              lambda: orquestar(dataset, nodo_hibrido, a.nodos)),
        (f"3b. Hibrido + numpy ({a.nodos}x{a.hilos})",
                                              lambda: orquestar(dataset, nodo_hibrido_numpy, a.nodos)),
    ]

    filas, t_seq = [], None
    for nombre, fn in escenarios:
        mediana, tiempos, (total, _) = medir(fn, a.repeticiones)
        t_seq = t_seq or mediana
        ok = total == esperado
        sp = t_seq / mediana
        filas.append(dict(escenario=nombre, mediana_s=mediana, tiempos=tiempos,
                          speedup=sp, resultado=total, correcto=ok))
        print(f"{nombre:<48} {mediana:8.3f} s  speedup={sp:5.2f}x  exacto={'SI' if ok else 'NO'}")

    json.dump(dict(n=len(dataset), cpus=os.cpu_count(), esperado=esperado, nodos=a.nodos,
                   hilos=a.hilos, repeticiones=a.repeticiones, filas=filas),
              open(a.salida, "w"), indent=2)
    print(f"\nGuardado en {a.salida}")
