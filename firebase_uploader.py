import logging
import math
import firebase_admin
from firebase_admin import credentials, firestore
from datetime import datetime
from typing import Dict, List, Any

logger = logging.getLogger(__name__)
SERVICE_ACCOUNT_PATH = "firebase-service-key.json"

_db = None

def get_db():
    global _db
    if _db is None:
        if not firebase_admin._apps:
            cred = credentials.Certificate(SERVICE_ACCOUNT_PATH)
            firebase_admin.initialize_app(cred)
        _db = firestore.client()
    return _db

def safe_float_val(val, default=0.0):
    """Convierte cualquier valor a float de forma segura."""
    try:
        if val is None or val == '' or val == 'N/A':
            return default
        if isinstance(val, str):
            val = val.replace("$", "").replace(",", "").replace("%", "").strip()
        return float(val)
    except (TypeError, ValueError):
        return default

def get_val(arr, idx, default=None):
    """Extrae valor de array bidimensional [[val], [val], ...]"""
    try:
        v = arr[idx][0]
        return default if v is None or v == '' or v == 'N/A' else v
    except (IndexError, TypeError):
        return default


# Inputs that materially feed the eight scores. Numeric zeroes (and known
# neutral placeholders) are marked ambiguous because this pipeline currently
# cannot distinguish a real zero from a default inserted after a failed fetch.
QUALITY_INPUTS = {
    'P1': [('Precio actual', 'Price Actual', 0), ('Precio objetivo', 'Target Mean Price', None), ('Analistas', 'Analyst Count', 0)],
    'P2': [('Crecimiento ingresos', 'Rev_Growth_YoY', 0), ('Margen bruto', 'Gross_Margin', 0), ('Margen operativo', 'Operating_Margin', 0), ('Momentum', 'Growth_Momentum', 'ESTABLE')],
    'P3': [('SMA 200', 'SMA_200', None), ('Tendencia SMA', 'SMA_Trend', 'N/A'), ('ATR', 'Volatility_ATR', 0)],
    'P4': [('Tasa de beats', 'Beat Rate', 0), ('Consistencia ponderada', 'Weighted Consistency', None), ('Tendencia de sorpresas', 'Surprise Trend', 'N/A'), ('Peor sorpresa', 'Worst Miss', 0)],
    'P5': [('PEG', 'PEG', 'N/A'), ('P/E forward', 'Forward PE', 'N/A'), ('FCF yield', 'FCF Yield', 0), ('Crecimiento FCF', 'FCF Growth YoY', 0)],
    'Solvencia': [('Cobertura de intereses', 'Interest Coverage', 0), ('Deuda/EBITDA', 'Debt/EBITDA', 'N/A')],
    'P6': [('Distancia a soporte', 'Dist a Soporte %', 0), ('Distancia a resistencia', 'Dist a Resistencia %', 0), ('Nivel de soporte cercano', 'Soporte Cercano', 0), ('Nivel de resistencia cercano', 'Resistencia Cercana', 0), ('Umbral ATR', 'ATR Threshold %', 0)],
    'P7': [('Williams %R actual', 'Williams %R (Current)', 0), ('Williams %R diario', 'Williams %R (Daily)', 0), ('Williams %R semanal', 'Williams %R (Weekly)', 0), ('Señal combinada', 'Williams Combined Signal', 'NEUTRAL')],
    'P8': [('Ratio de volumen', 'Volume Ratio', 1), ('Tendencia OBV', 'OBV Trend', 'N/A'), ('Divergencia precio/volumen', 'Price-Volume Div', 'N/A'), ('Nivel MFI', 'MFI Level', 'N/A')],
}

def build_data_quality(all_results: Dict[str, List], idx: int, generated_at: str) -> dict:
    principles = {}
    totals = {'present': 0, 'ambiguous': 0, 'unavailable': 0, 'invalid': 0}
    for principle, metrics in QUALITY_INPUTS.items():
        statuses = {}
        counts = {'present': 0, 'ambiguous': 0, 'unavailable': 0, 'invalid': 0}
        for label, key, fallback in metrics:
            value = get_val(all_results.get(key, []), idx, None)
            if value is None or (isinstance(value, str) and value.strip().upper() in ('', 'N/A', 'NONE', 'NAN')):
                status = 'unavailable'
            elif isinstance(fallback, str):
                status = 'ambiguous' if str(value).strip().upper() == fallback.upper() else 'present'
            else:
                numeric = safe_float_val(value, float('nan'))
                if not math.isfinite(numeric):
                    status = 'invalid'
                elif key in ('Price Actual', 'Target Mean Price', 'SMA_200') and numeric <= 0:
                    status = 'invalid'
                elif key in ('Analyst Count', 'Volatility_ATR', 'Volume Ratio') and numeric < 0:
                    status = 'invalid'
                elif key == 'Beat Rate' and not 0 <= numeric <= 1:
                    status = 'invalid'
                elif key.startswith('Williams %R') and not -100 <= numeric <= 0:
                    status = 'invalid'
                elif fallback == 0 and numeric == 0:
                    status = 'unavailable' if label in ('Precio actual', 'Precio objetivo', 'Analistas', 'SMA 200') else 'ambiguous'
                elif fallback == 1 and numeric == 1:
                    status = 'ambiguous'
                else:
                    status = 'present'
            statuses[label] = {'status': status, 'value': value}
            counts[status] += 1
            totals[status] += 1
        principles[principle] = {'metrics': statuses, **counts, 'total': len(metrics)}
    return {
        'principles': principles,
        'summary': {**totals, 'total': sum(totals.values())},
        'generatedAt': generated_at,
        'metricSourceDatesTracked': False,
        'metricProvidersTracked': False,
        'note': 'Se revisa disponibilidad, placeholders conocidos y rangos básicos. Ceros/neutrales predeterminados son ambiguos; no se guarda proveedor ni fecha por métrica.',
    }

def firestore_safe(value):
    """Normaliza recursivamente valores NumPy y no finitos antes de subir JSON anidado."""
    if isinstance(value, dict):
        return {str(key): firestore_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [firestore_safe(item) for item in value]
    if hasattr(value, 'item'):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value

def upload_to_firestore(all_results: Dict[str, List], symbols: List[str], version: str = '6.3'):
    """
    Sube los datos de los 8 principios a Firestore PRESERVANDO tickers no actualizados.
    Usa merge=True a nivel de campo individual para no borrar datos existentes.
    """
    db = get_db()
    
    now_str = datetime.now().isoformat()
    
    # 1. LEER datos existentes de Firestore para PRESERVAR tickers no en este batch
    existing_tickers_by_p = {}  # p_key -> set de tickers existentes
    existing_data_by_p = {}     # p_key -> {ticker: data_dict}
    
    for p_num in range(1, 9):
        p_key = f'P{p_num}'
        try:
            doc = db.collection('portafolio').document(p_key).get()
            if doc.exists:
                data = doc.to_dict()
                tickers_list = data.get('tickers', [])
                existing_tickers_by_p[p_key] = {t['ticker'] for t in tickers_list if 'ticker' in t}
                existing_data_by_p[p_key] = {t['ticker']: t for t in tickers_list if 'ticker' in t}
                # P1 guarda las explicaciones y calidad en documentos aparte para
                # mantenerse por debajo del límite de 1 MiB de Firestore.
                if p_key == 'P1':
                    for diagnostic_id in data.get('diagnosticShards', []):
                        diagnostic_doc = db.collection('portafolio').document(diagnostic_id).get()
                        if not diagnostic_doc.exists:
                            continue
                        for diagnostic in diagnostic_doc.to_dict().get('tickers', []):
                            ticker = diagnostic.get('ticker')
                            if ticker in existing_data_by_p[p_key]:
                                existing_data_by_p[p_key][ticker].update({
                                    key: diagnostic.get(key)
                                    for key in ('dataQuality', 'scoreExplanation')
                                    if key in diagnostic
                                })
                logger.info(f"📖 {p_key}: {len(tickers_list)} tickers existentes cargados")
            else:
                existing_tickers_by_p[p_key] = set()
                existing_data_by_p[p_key] = {}
        except Exception as e:
            logger.warning(f"⚠️ No se pudieron leer datos existentes de {p_key}: {e}")
            existing_tickers_by_p[p_key] = set()
            existing_data_by_p[p_key] = {}
    
    # 2. Construir nuevos datos MERGEADOS (existentes + nuevos)
    batch_symbols = set(s.strip().upper() for s in symbols)
    
    for p_num in range(1, 9):
        p_key = f'P{p_num}'
        
        # Empezar con tickers existentes
        merged_tickers = []
        merged_tickers_dict = {}
        
        # Preservar tickers existentes que NO están en este batch
        for ticker, data in existing_data_by_p.get(p_key, {}).items():
            if ticker not in batch_symbols:
                merged_tickers_dict[ticker] = data
        
        logger.info(f"🔒 {p_key}: {len(merged_tickers_dict)} tickers preservados")
    
    # 3. Construir datos de tickers en este batch
    for i, sym in enumerate(symbols):
        sym_upper = sym.strip().upper()
        
        # ========== P1 - PRECIO OBJETIVO ==========
        tp = get_val(all_results.get('Target Mean Price', []), i)
        pa = get_val(all_results.get('Price Actual', []), i, 0)
        ac = get_val(all_results.get('Analyst Count', []), i, 0)

        tp_float = safe_float_val(tp)
        pa_float = safe_float_val(pa)

        upside = 0
        if tp_float and pa_float and pa_float > 0:
            upside = (tp_float - pa_float) / pa_float

        cartera_val = str(get_val(all_results.get('Cartera', []), i, 'No'))
        if cartera_val.lower() in ('sí', 'si', 'yes', '1', 'true'):
            cartera_val = 'Sí'
        else:
            cartera_val = 'No'
        
        p1_data = {
            'ticker': sym_upper,
            'cartera': cartera_val,
            'priceTarget': tp_float,
            'priceActual': pa_float,
            'numAnalysts': int(safe_float_val(ac, 0)),
            'targetDispersion': str(get_val(all_results.get('Target Dispersion', []), i, 'N/A')),
            'scoreP1': safe_float_val(get_val(all_results.get('Score_Precio', []), i, 50)),
            'upsideCalculado': upside,
            'scoreFinal': safe_float_val(get_val(all_results.get('Score_Final', []), i, 50)),
            'grade': str(get_val(all_results.get('Grade', []), i, 'C')),
            'lastUpdate': now_str,
        }
        merged_tickers_dict[sym_upper] = p1_data

        # ========== P2 - CRECIMIENTO ==========
        rev = safe_float_val(get_val(all_results.get('Rev_Growth_YoY', []), i, 0))
        om = safe_float_val(get_val(all_results.get('Operating_Margin', []), i, 0))
        gm = safe_float_val(get_val(all_results.get('Gross_Margin', []), i, 0))
        est = safe_float_val(get_val(all_results.get('Earning Estimate AVG', []), i, 0))
        est_growth = est
        moat = (gm * 0.5 + om * 0.5) if gm and om else 0
        tipo = 'CRECIMIENTO SANO'
        if rev > 0.5:
            tipo = 'CRECIMIENTO AGRESIVO'
        elif rev < 0:
            tipo = 'CRECIMIENTO NEGATIVO'
        momentum = str(get_val(all_results.get('Growth_Momentum', []), i, 'ESTABLE'))

        p2_data = {
            'ticker': sym_upper,
            'revenueGrowth': rev,
            'estimateGrowth': est_growth,
            'operatingMargin': om,
            'grossMargin': gm,
            'growthMomentum': momentum,
            'moat': moat,
            'tipo': tipo,
            'scoreP2': safe_float_val(get_val(all_results.get('Score_Crecimiento', []), i, 50)),
            'lastUpdate': now_str,
        }
        # Merge con existente si hay más campos
        if sym_upper in existing_data_by_p.get('P2', {}):
            existing_p2 = existing_data_by_p['P2'][sym_upper].copy()
            existing_p2.update(p2_data)
            p2_data = existing_p2
        merged_tickers_dict[sym_upper] = p2_data  # Esto es para P2, necesitamos estructura separada

    # CORRECCIÓN: Necesitamos un dict por principio
    # Rehacemos la estructura correctamente:
    
    # Reiniciar merged por principio
    merged_by_principio = {}
    for p_num in range(1, 9):
        p_key = f'P{p_num}'
        merged_by_principio[p_key] = {}
        # Preservar existentes
        for ticker, data in existing_data_by_p.get(p_key, {}).items():
            if ticker not in batch_symbols:
                merged_by_principio[p_key][ticker] = data

    # Ahora sí, construir cada principio
    for i, sym in enumerate(symbols):
        sym_upper = sym.strip().upper()
        
        # P1
        tp = get_val(all_results.get('Target Mean Price', []), i)
        pa = get_val(all_results.get('Price Actual', []), i, 0)
        ac = get_val(all_results.get('Analyst Count', []), i, 0)
        tp_float = safe_float_val(tp)
        pa_float = safe_float_val(pa)
        upside = (tp_float - pa_float) / pa_float if tp_float and pa_float and pa_float > 0 else 0
        cartera_val = str(get_val(all_results.get('Cartera', []), i, 'No'))
        cartera_val = 'Sí' if cartera_val.lower() in ('sí', 'si', 'yes', '1', 'true') else 'No'
        
                # ── Reconstruir P1 preservando campos que solo se calculan en modo DEEP ──
        p1_base = {
            'ticker': sym_upper, 'cartera': cartera_val,
            'priceTarget': tp_float, 'priceActual': pa_float,
            'numAnalysts': int(safe_float_val(ac, 0)),
            'targetDispersion': str(get_val(all_results.get('Target Dispersion', []), i, 'N/A')),
            'scoreP1': safe_float_val(get_val(all_results.get('Score_Precio', []), i, 50)),
            'upsideCalculado': upside,
            'scoreFinal': safe_float_val(get_val(all_results.get('Score_Final', []), i, 50)),
            'grade': str(get_val(all_results.get('Grade', []), i, 'C')),
            'lastUpdate': now_str,
            'sector': str(get_val(all_results.get('Sector', []), i, 'N/A')),
            'sectorNormalized': str(get_val(all_results.get('Sector Normalized', []), i, 'No')),
            'scoreDispersion': safe_float_val(get_val(all_results.get('Score_Dispersion', []), i, 0), 0),
            'nombre': sym_upper,
            'alertas': str(get_val(all_results.get('Alertas', []), i, '')),
            'dataQuality': build_data_quality(all_results, i, now_str),
            'scoreExplanation': firestore_safe(get_val(all_results.get('_Score Explanation', []), i, None)),
        }

        # Campos FMP: solo actualizar si vienen con valor real; si no, preservar el anterior
        previous = existing_data_by_p.get('P1', {}).get(sym_upper, {})

        piotroski_new = get_val(all_results.get('Piotroski F-Score', []), i, None)
        p1_base['piotroski'] = piotroski_new if piotroski_new is not None else previous.get('piotroski', 'N/A')

        altman_new = get_val(all_results.get('Altman Z-Score', []), i, None)
        p1_base['altmanZ'] = altman_new if altman_new is not None else previous.get('altmanZ', 'N/A')

        altman_zone_new = get_val(all_results.get('Altman Zone', []), i, None)
        p1_base['altmanZone'] = altman_zone_new if altman_zone_new is not None else previous.get('altmanZone', 'N/A')

        riskcap_new = get_val(all_results.get('Risk Cap', []), i, None)
        if riskcap_new is not None:
            p1_base['riskCap'] = safe_float_val(riskcap_new, 100)
        else:
            p1_base['riskCap'] = previous.get('riskCap', 100)

        cap_reasons_new = get_val(all_results.get('Cap Reasons', []), i, None)
        p1_base['capReasons'] = str(cap_reasons_new) if cap_reasons_new is not None else previous.get('capReasons', '')

        merged_by_principio['P1'][sym_upper] = p1_base

        # P2
        rev = safe_float_val(get_val(all_results.get('Rev_Growth_YoY', []), i, 0))
        om = safe_float_val(get_val(all_results.get('Operating_Margin', []), i, 0))
        gm = safe_float_val(get_val(all_results.get('Gross_Margin', []), i, 0))
        est = safe_float_val(get_val(all_results.get('Earning Estimate AVG', []), i, 0))
        moat = (gm * 0.5 + om * 0.5) if gm and om else 0
        tipo = 'CRECIMIENTO AGRESIVO' if rev > 0.5 else 'CRECIMIENTO NEGATIVO' if rev < 0 else 'CRECIMIENTO SANO'
        
        merged_by_principio['P2'][sym_upper] = {
            'ticker': sym_upper, 'revenueGrowth': rev,
            'estimateGrowth': est, 'operatingMargin': om,
            'grossMargin': gm,
            'growthMomentum': str(get_val(all_results.get('Growth_Momentum', []), i, 'ESTABLE')),
            'moat': moat, 'tipo': tipo,
            'scoreP2': safe_float_val(get_val(all_results.get('Score_Crecimiento', []), i, 50)),
            'lastUpdate': now_str,
        }

        # P3
        sma = get_val(all_results.get('SMA_200', []), i)
        sma_float = safe_float_val(sma.replace('$', '') if isinstance(sma, str) and '$' in sma else sma, 0)
        trend = str(get_val(all_results.get('SMA_Trend', []), i, 'N/A'))
        ratio = pa_float / sma_float if sma_float and sma_float > 0 else 0
        if pa_float < sma_float:
            estado = 'TENDENCIA BAJISTA'
        elif ratio <= 1.05:
            estado = 'ZONA DE COMPRA (Soporte)'
        elif ratio <= 1.15:
            estado = 'ACUMULAR'
        elif ratio <= 1.30:
            estado = 'SUBIENDO'
        else:
            estado = 'SOBREEXTENDIDO'
            
        merged_by_principio['P3'][sym_upper] = {
            'ticker': sym_upper, 'priceActual': pa_float,
            'sma200': sma_float, 'smaTrend': trend.strip(),
            'volatilityATR': safe_float_val(get_val(all_results.get('Volatility_ATR', []), i, 0)),
            'estado': estado,
            'scoreP3': safe_float_val(get_val(all_results.get('Score_Tendencia', []), i, 50)),
            'lastUpdate': now_str,
        }

        # P4
        beat = safe_float_val(get_val(all_results.get('Beat Rate', []), i, 0))
        wc_raw = get_val(all_results.get('Weighted Consistency', []), i, 0)
        recent4q_raw = get_val(all_results.get('Recent 4Q Avg', []), i, 0)
        
        merged_by_principio['P4'][sym_upper] = {
            'ticker': sym_upper, 'beatRate': beat,
            'weightedConsistency': safe_float_val(wc_raw, 0.0),
            'surpriseTrend': str(get_val(all_results.get('Surprise Trend', []), i, 'N/A')),
            'worstMiss': safe_float_val(get_val(all_results.get('Worst Miss', []), i, 0)),
            'recent4QAvg': safe_float_val(recent4q_raw, 0.0),
            'revenueSurprise4Q': str(get_val(all_results.get('Revenue Surprise 4Q', []), i, 'N/A')),
            'earningsWindow': str(get_val(all_results.get('Earnings Window', []), i, 'N/A')),
            'scoreP4': safe_float_val(get_val(all_results.get('Score_Consistencia', []), i, 50)),
            'lastUpdate': now_str,
        }

        # P5
        peg_raw = get_val(all_results.get('PEG', []), i, 'N/A')
        pe_raw = get_val(all_results.get('Forward PE', []), i, 'N/A')
        pe_hist = get_val(all_results.get('P/E Promedio 6 meses', []), i, 'N/A')
        fcf_yield = safe_float_val(get_val(all_results.get('FCF Yield', []), i, 0))
        debt_raw = str(get_val(all_results.get('Debt/EBITDA', []), i, 'N/A'))
        fcf_growth = safe_float_val(get_val(all_results.get('FCF Growth YoY', []), i, 0))
        interest_cov = safe_float_val(get_val(all_results.get('Interest Coverage', []), i, 0))
        fcf_margin = safe_float_val(get_val(all_results.get('FCF Margin', []), i, 0))
        fcf_ni = safe_float_val(get_val(all_results.get('FCF/NI Ratio', []), i, 0))
        total_cash = safe_float_val(get_val(all_results.get('Total Cash', []), i, 0))
        op_expense = safe_float_val(get_val(all_results.get('Operating Expense TTM', []), i, 0))
        op_expense_monthly = op_expense / 12 if op_expense else 0
        months_cash = total_cash / op_expense_monthly if op_expense_monthly > 0 else 0
        total_debt_str = str(get_val(all_results.get('Total Debt (mrq)', []), i, '$0'))
        total_debt = safe_float_val(total_debt_str.replace('$', '').replace(',', ''), 0)
        interest_exp_str = str(get_val(all_results.get('Interest Expense', []), i, 'N/A'))
        interest_exp = safe_float_val(interest_exp_str.replace('$', '').replace(',', ''), 0)
        interest_rate = (interest_exp / total_debt) * 100 if total_debt > 0 and interest_exp > 0 else 0
        years_pay = str(get_val(all_results.get('Years to Pay Debt', []), i, 'N/A'))
        debt_ebitda_num = safe_float_val(debt_raw.replace('$', '').replace(',', ''), 0)
        
        # Clasificaciones
        peg_num = safe_float_val(peg_raw, 0)
        pe_num = safe_float_val(pe_raw, 0)
        if peg_num > 0:
            pe_clasif = "EXCELENTE (Growth)" if peg_num < 1.2 else "PRECIO JUSTO" if peg_num < 2 else "CARO (Sobrecrecido)"
        elif pe_num > 0:
            pe_clasif = "BARATO" if pe_num < 15 else "MOD. BARATO" if pe_num < 20 else "MODERADO" if pe_num <= 39.9 else "CARO" if pe_num <= 59 else "MUY CARO"
        else:
            pe_clasif = "N/A"
        
        fcf_quality = "N/A" if fcf_ni == 0 else "EXCELENTE" if fcf_ni >= 1.2 else "BUENA" if fcf_ni >= 0.9 else "ACEPTABLE" if fcf_ni >= 0.7 else "CUESTIONABLE"
        cash_clasif = "SIN DATOS" if months_cash == 0 else "Optimizada" if months_cash < 6 else "Ideal" if months_cash < 12 else "Rica" if months_cash >= 12 else "Inestable"
        debt_clasif = "Deuda Excelente" if interest_rate < 2 else "Deuda Razonable" if interest_rate <= 5 else "Deuda Costosa"
        debt_level = "SIN DEUDA" if debt_raw == "N/A" or debt_ebitda_num == 0 else "MUY BAJA" if debt_ebitda_num < 1 else "BAJA" if debt_ebitda_num < 2 else "MODERADA" if debt_ebitda_num < 3 else "ALTA" if debt_ebitda_num < 4 else "MUY ALTA"
        payoff_speed = "N/A" if years_pay == "N/A" else "SIN DEUDA" if total_debt == 0 else "MUY RÁPIDO" if safe_float_val(years_pay, 0) < 2 else "RÁPIDO" if safe_float_val(years_pay, 0) < 4 else "MODERADO" if safe_float_val(years_pay, 0) < 7 else "LENTO" if safe_float_val(years_pay, 0) < 10 else "MUY LENTO"

        merged_by_principio['P5'][sym_upper] = {
            'ticker': sym_upper,
            'peg': str(peg_raw) if peg_raw != 'N/A' else 'N/A',
            'forwardPE': str(pe_raw) if pe_raw != 'N/A' else 'N/A',
            'peHistorico': str(pe_hist) if pe_hist != 'N/A' else 'N/A',
            'fcfYield': fcf_yield,
            'debtEbitda': str(debt_raw) if debt_raw != 'N/A' else 'N/A',
            'fcfGrowth': fcf_growth,
            'interestCoverage': interest_cov,
            'fcfMargin': fcf_margin,
            'fcfNIRatio': fcf_ni,
            'fcfQuality': fcf_quality,
            'peClasificacion': pe_clasif,
            'totalCash': total_cash,
            'opExpenseTTM': op_expense,
            'opExpenseMonthly': op_expense_monthly,
            'monthsCash': months_cash,
            'cashClasificacion': cash_clasif,
            'totalDebt': total_debt,
            'interestExpense': interest_exp,
            'interestRate': interest_rate,
            'debtEquity': str(get_val(all_results.get('Debt/Equity', []), i, 'N/A')),
            'yearsPayDebt': years_pay,
            'debtClasificacion': debt_clasif,
            'debtLevel': debt_level,
            'payoffSpeed': payoff_speed,
            'revenueEstimate': str(get_val(all_results.get('Revenue Estimate AVG', []), i, 'N/A')),
            'profitMargin': safe_float_val(get_val(all_results.get('Profit Margin', []), i, 0)),
            'futureEPS': str(get_val(all_results.get('Future EPS', []), i, 'N/A')),
            'expectedPE': str(get_val(all_results.get('Expected PE', []), i, 'N/A')),
            'expectedReturnEPS': str(get_val(all_results.get('Expected Return (EPS)', []), i, 'N/A')),
            'expectedReturnRev': str(get_val(all_results.get('Expected Return (Rev)', []), i, 'N/A')),
            'expectedReturnAnalyst': str(get_val(all_results.get('Expected Return (Analyst)', []), i, 'N/A')),
            'expectedReturnConsensus': str(get_val(all_results.get('Expected Return (Consensus)', []), i, 'N/A')),
            'scoreP5': safe_float_val(get_val(all_results.get('Score_Valoracion', []), i, 50)),
            'scoreSolvencia': get_val(all_results.get('_Score Solvencia', []), i, None),
            'lastUpdate': now_str,
        }

        # P6
        merged_by_principio['P6'][sym_upper] = {
            'ticker': sym_upper,
            'posicionSR': str(get_val(all_results.get('Posición S/R', []), i, 'N/A')),
            'distSoporte': safe_float_val(get_val(all_results.get('Dist a Soporte %', []), i, 0)),
            'distResistencia': safe_float_val(get_val(all_results.get('Dist a Resistencia %', []), i, 0)),
            'soporteCercano': safe_float_val(get_val(all_results.get('Soporte Cercano', []), i, 0)),
            'resistenciaCercana': safe_float_val(get_val(all_results.get('Resistencia Cercana', []), i, 0)),
            'soportes': str(get_val(all_results.get('Soportes', []), i, 'N/A')),
            'resistencias': str(get_val(all_results.get('Resistencias', []), i, 'N/A')),
            'fibonacci': str(get_val(all_results.get('Fibonacci Cerca', []), i, 'N/A')),
            'fuerzaSoporte': safe_float_val(get_val(all_results.get('Fuerza Soporte', []), i, 0)),
            'fuerzaResistencia': safe_float_val(get_val(all_results.get('Fuerza Resistencia', []), i, 0)),
            'atrThreshold': safe_float_val(get_val(all_results.get('ATR Threshold %', []), i, 0.02)),
            'min200d': safe_float_val(get_val(all_results.get('Min 200d', []), i, 0)),
            'max200d': safe_float_val(get_val(all_results.get('Max 200d', []), i, 0)),
            'scoreP6': safe_float_val(get_val(all_results.get('Score_Soportes', []), i, 50)),
            'lastUpdate': now_str,
        }

        # P7
        merged_by_principio['P7'][sym_upper] = {
            'ticker': sym_upper,
            'williamsCurrent': safe_float_val(get_val(all_results.get('Williams %R (Current)', []), i, 0)),
            'williamsDaily': safe_float_val(get_val(all_results.get('Williams %R (Daily)', []), i, 0)),
            'williamsWeekly': safe_float_val(get_val(all_results.get('Williams %R (Weekly)', []), i, 0)),
            'williams1w': safe_float_val(get_val(all_results.get('Williams %R (1w ago)', []), i, 0)),
            'williams2w': safe_float_val(get_val(all_results.get('Williams %R (2w ago)', []), i, 0)),
            'williamsLookback': int(safe_float_val(get_val(all_results.get('Williams Lookback', []), i, 14))),
            'williamsATR': safe_float_val(get_val(all_results.get('Williams ATR%', []), i, 0.02)),
            'williamsDivergence': str(get_val(all_results.get('Williams Divergence', []), i, 'NEUTRAL')),
            'williamsDivStrength': safe_float_val(get_val(all_results.get('Williams Div Strength', []), i, 0)),
            'williamsCombinedSignal': str(get_val(all_results.get('Williams Combined Signal', []), i, 'NEUTRAL')),
            'williamsCombinedStrength': safe_float_val(get_val(all_results.get('Williams Combined Strength', []), i, 0)),
            'williamsSignalStrength': safe_float_val(get_val(all_results.get('Williams Signal Strength', []), i, 0)),
            'williamsSignalQuality': str(get_val(all_results.get('Williams Signal Quality', []), i, 'BAJA')),
            'williamsState': str(get_val(all_results.get('Williams State', []), i, 'NEUTRAL')),
            'scoreP7': safe_float_val(get_val(all_results.get('Score_Williams', []), i, 50)),
            'lastUpdate': now_str,
        }

        # P8
        merged_by_principio['P8'][sym_upper] = {
            'ticker': sym_upper,
            'volumeRatio': safe_float_val(get_val(all_results.get('Volume Ratio', []), i, 1)),
            'volumeLevel': str(get_val(all_results.get('Volume Level', []), i, 'N/A')),
            'obvTrend': str(get_val(all_results.get('OBV Trend', []), i, 'N/A')),
            'mfiLevel': str(get_val(all_results.get('MFI Level', []), i, 'N/A')),
            'mfi': safe_float_val(get_val(all_results.get('MFI', []), i, 50)),
            'priceVolumeDiv': str(get_val(all_results.get('Price-Volume Div', []), i, 'N/A')),
            'scoreP8': safe_float_val(get_val(all_results.get('Score_Volumen', []), i, 50)),
            'priceChange20d': 0,
            'volChange20d': 0,
            'lastUpdate': now_str,
        }

    # 4. Subir a Firestore
    batch = db.batch()

    # Mantener el documento principal P1 ligero: los diagnósticos detallados
    # se guardan en bloques pequeños y se enlazan desde P1.
    p1_tickers = list(merged_by_principio['P1'].values())
    diagnostic_tickers = []
    for ticker_data in p1_tickers:
        quality = ticker_data.pop('dataQuality', None)
        explanation = ticker_data.pop('scoreExplanation', None)
        if quality is not None or explanation is not None:
            diagnostic_tickers.append({
                'ticker': ticker_data.get('ticker'),
                'dataQuality': quality,
                'scoreExplanation': explanation,
            })
    diagnostic_shards = []
    shard_size = 30
    for start in range(0, len(diagnostic_tickers), shard_size):
        shard_id = f"P1_diag_{start // shard_size:03d}"
        diagnostic_shards.append(shard_id)
        batch.set(db.collection('portafolio').document(shard_id), {
            'tickers': firestore_safe(diagnostic_tickers[start:start + shard_size]),
            'updatedAt': now_str,
        }, merge=True)
    
    for p_num in range(1, 9):
        p_key = f'P{p_num}'
        tickers_list = list(merged_by_principio[p_key].values())
        
        doc_ref = db.collection('portafolio').document(p_key)
        batch.set(doc_ref, {
            'tickers': tickers_list,
            'count': len(tickers_list),
            'updatedAt': now_str,
            **({'diagnosticShards': diagnostic_shards} if p_key == 'P1' else {}),
        }, merge=True)
        
        logger.info(f"📤 {p_key}: {len(tickers_list)} tickers totales ({len(batch_symbols)} actualizados + {len(tickers_list) - len(batch_symbols)} preservados)")

    # Metadata
    meta_ref = db.collection('portafolio').document('metadata')
    batch.set(meta_ref, {
        'lastUpdate': now_str,
        'totalTickers': sum(len(merged_by_principio[f'P{p}']) for p in range(1, 9)) // 8,
        'version': version,
        'source': 'main_V6.py',
        'lastBatchSize': len(symbols),
        'lastBatchTickers': list(batch_symbols),
    }, merge=True)

    batch.commit()
    logger.info(f"✅ Firestore actualizado: {len(symbols)} tickers actualizados, datos preservados")
    logger.info(f"   Timestamp: {now_str}")
