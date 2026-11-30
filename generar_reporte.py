"""Genera reporte_tecnico.pdf a partir de resultados.json. Uso: python generar_reporte.py "Tu Nombre" https://github.com/usuario/repo"""
import json, sys
from reportlab.lib.pagesizes import letter
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, Preformatted

autor = sys.argv[1] if len(sys.argv) > 1 else "Abraham Jacquez Carranza"
repo = sys.argv[2] if len(sys.argv) > 2 else "https://github.com/Abraham-arty/Computo_distribuido"
R = json.load(open("resultados.json"))
S = getSampleStyleSheet(); N = S["Normal"]; H = S["Heading2"]
P = lambda t, s=N: Paragraph(t, s)
f = R["filas"]; seq = f[0]["mediana_s"]
nodos, hilos, cpus = R["nodos"], R["hilos"], R["cpus"]

filas = [["Escenario", "Mediana (s)", "Speedup", "Eficiencia", "Suma exacta"]]
for i, x in enumerate(f):
    procs = {0: 1, 1: nodos}.get(i, nodos)
    ef = x["speedup"] / min(procs, cpus) if i else 1.0
    filas.append([x["escenario"], f'{x["mediana_s"]:.3f}', f'{x["speedup"]:.2f}x', f"{ef*100:.0f}%",
                  "SI" if x["correcto"] else "NO"])
t = Table(filas, colWidths=[230, 65, 55, 60, 60])
t.setStyle(TableStyle([("BACKGROUND", (0,0), (-1,0), colors.HexColor("#1F3A5F")),
    ("TEXTCOLOR", (0,0), (-1,0), colors.white), ("GRID", (0,0), (-1,-1), .5, colors.grey),
    ("FONTSIZE", (0,0), (-1,-1), 8.5), ("ALIGN", (1,0), (-1,-1), "CENTER")]))

mejor = max(f[1:], key=lambda x: x["speedup"])
st = [P("Reporte Técnico: Análisis Híbrido de Transacciones", S["Title"]),
 P(f"Cómputo de Alto Rendimiento (E-CAR-3), Unidad III &middot; Autor: {autor}"), Spacer(1, 10),
 P("1. Arquitectura", H),
 P(f"Pipeline de dos niveles. <b>Macro (memoria distribuida):</b> un Orquestador divide el dataset "
   f"({R['n']:,} transacciones) en {nodos} lotes (Scatter), los envía a {nodos} procesos independientes mediante "
   f"<i>multiprocessing.Pool</i> (paso de mensajes con serialización) y consolida los subtotales con un Reduce. "
   f"<b>Micro (memoria compartida):</b> cada nodo reparte su fragmento entre {hilos} hilos que filtran las "
   f"transacciones &gt; 500 (fraudulentas) y acumulan en una variable compartida protegida por un <i>Lock</i>."),
 P("2. Sincronización y correctness", H),
 P("Cada hilo calcula su suma parcial <i>fuera</i> de la región crítica y toma el Lock una sola vez para "
   "acumular, de modo que la exclusión mutua evita condiciones de carrera sin crear un cuello de botella. "
   "La división de datos reparte el residuo (len % n) para no perder transacciones. El resultado se valida "
   f"contra la fórmula cerrada (850 por ciclo &times; ciclos = {R['esperado']:,})."),
 P("3. Matriz de rendimiento", H),
 P(f"Mediana de {R['repeticiones']} repeticiones. CPUs lógicas disponibles: {cpus}. "
   "Speedup = T<sub>secuencial</sub> / T<sub>paralelo</sub>; Eficiencia = Speedup / procesos útiles."),
 Spacer(1, 6), t, Spacer(1, 10),
 P("4. Análisis y conclusiones", H),
 P(f"El mejor escenario paralelo fue <b>{mejor['escenario']}</b> con speedup {mejor['speedup']:.2f}x. "
   "Hay tres factores que explican los resultados: (a) el costo de serializar (pickle) los lotes hacia cada "
   "proceso es proporcional al tamaño de los datos y penaliza tareas tan simples como una suma; "
   "(b) el <b>GIL</b> de CPython impide que los hilos ejecuten bytecode Python en paralelo, por lo que "
   "en la variante pura los hilos aportan concurrencia pero no aceleración CPU-bound; "
   "(c) la variante con numpy sí aprovecha los hilos porque sus operaciones liberan el GIL. "
   "El Speedup real está acotado por el número de núcleos físicos (Ley de Amdahl: la fase secuencial de "
   "Scatter/Reduce limita la ganancia)."),
 P("5. Reproducibilidad", H),
 Preformatted("docker build -t hibrido .\ndocker run --rm --cpus=4 hibrido", S["Code"]),
 P(f"Repositorio: {repo}")]
SimpleDocTemplate("reporte_tecnico.pdf", pagesize=letter).build(st)
print("reporte_tecnico.pdf generado")
