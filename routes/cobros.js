const express = require('express');
const router = express.Router();
const { sql, getPool, getServers } = require('../db');
const { executeWrite, writeResponse, paginatedResponse, padProfit } = require('../helpers/multiSede');
const { getProximoConsecutivo } = require('../helpers/consecutivos');
const { syncSaldoBanco } = require('../helpers/bancoSaldo');

/**
 * Resuelve la etiqueta de retención de Timbre Fiscal (ej. 1X1000, 5X1000, 1X5000 o %).
 */
function resolveTimbreTag(timbreData) {
    const rawTag = String(timbreData?.etiqueta || '').trim();
    if (rawTag) {
        return rawTag.toUpperCase().slice(0, 15);
    }
    const factor = Number(timbreData?.porc ?? timbreData?.alicuota ?? (timbreData?.porcentaje != null ? Number(timbreData.porcentaje) / 100 : 0.001));
    if (!Number.isFinite(factor) || factor <= 0) return '1X1000';
    if (Math.abs(factor - 0.001) < 1e-6) return '1X1000';
    if (Math.abs(factor - 0.005) < 1e-6) return '5X1000';
    if (Math.abs(factor - 0.0002) < 1e-6) return '1X5000';
    return `${+(factor * 100).toFixed(4)}%`;
}

/**
 * Obtiene el tipo de documento Profit ('IVAN' para débito, 'IVAP' para N/CR) y su próximo consecutivo.
 */
async function resolveIvaRetentionDocInfo(transaction, { isNcLine, sucuCode }) {
    let retDocType = 'IVAN';
    if (isNcLine) {
        const resTipo = await transaction.request()
            .query("SELECT TOP 1 RTRIM(co_tipo_doc) AS co_tipo_doc FROM saTipoDocumento WHERE UPPER(LTRIM(RTRIM(co_tipo_doc))) = 'IVAP'");
        if (resTipo.recordset.length > 0) {
            retDocType = 'IVAP';
        }
    }

    const consecutivoCandidates = retDocType === 'IVAP'
        ? ['DOC_VEN_IVAP', 'DOC_VEN_IVAN']
        : ['DOC_VEN_IVAN'];

    let nextNum = null;
    for (const consecCode of consecutivoCandidates) {
        try {
            const rSuc = await transaction.request()
                .input('sCo_Sucur', sql.Char(6), padProfit(sucuCode, 6))
                .input('sCo_Consecutivo', sql.Char(16), padProfit(consecCode, 16))
                .execute('pConsecutivoProximo');
            nextNum = rSuc.recordset?.[0]?.ProximoConsecutivo?.trim();
            if (nextNum) break;
        } catch (_) {
            // Intentar consecutivo global sin sucursal
        }
        try {
            const rGlob = await transaction.request()
                .input('sCo_Sucur', sql.Char(6), '')
                .input('sCo_Consecutivo', sql.Char(16), padProfit(consecCode, 16))
                .execute('pConsecutivoProximo');
            nextNum = rGlob.recordset?.[0]?.ProximoConsecutivo?.trim();
            if (nextNum) break;
        } catch (_) {
            // Intentar siguiente candidato
        }
    }

    if (!nextNum) {
        throw new Error(`No se pudo obtener el próximo consecutivo para el documento ${retDocType}.`);
    }

    return { retDocType, retDocNum: nextNum };
}

/**
 * Resuelve el documento de origen (factura afectada) y su condición fiscal para una Nota de Crédito (N/CR).
 */
async function resolveNcrOriginDoc(transaction, { nroDoc, docOrig, nroOrig, defaultFiscalSucu }) {
    const cleanNroDoc = (nroDoc || '').trim();
    const cleanDocOrig = (docOrig || '').trim().toUpperCase();
    const cleanNroOrig = (nroOrig || '').trim();

    let numDocOrig = null;
    let tipoDocOrig = 'FACT';

    const rDevo = await transaction.request()
        .input('nro_doc', sql.VarChar(20), cleanNroDoc)
        .input('doc_orig', sql.VarChar(10), cleanDocOrig)
        .input('nro_orig', sql.VarChar(20), cleanNroOrig)
        .query(`
            SELECT TOP 1
                LTRIM(RTRIM(r_orig.num_doc)) AS num_doc_orig,
                ISNULL(NULLIF(LTRIM(RTRIM(r_orig.tipo_doc)), ''), 'FACT') AS tipo_doc_orig
            FROM saDevolucionCliente dc
            INNER JOIN saDevolucionClienteReng r_orig ON dc.doc_num = r_orig.doc_num
            WHERE dc.anulado = 0
              AND (
                  (@doc_orig = 'DEVO' AND dc.doc_num = @nro_orig)
                  OR dc.nro_doc = @nro_doc
              )
              AND NULLIF(LTRIM(RTRIM(r_orig.num_doc)), '') IS NOT NULL
            ORDER BY r_orig.reng_num ASC
        `);

    if (rDevo.recordset.length > 0 && rDevo.recordset[0].num_doc_orig) {
        numDocOrig = rDevo.recordset[0].num_doc_orig.trim();
        tipoDocOrig = (rDevo.recordset[0].tipo_doc_orig || 'FACT').trim();
    } else if (['FACT', 'N/DB', 'NDEB'].includes(cleanDocOrig) && cleanNroOrig) {
        numDocOrig = cleanNroOrig;
        tipoDocOrig = cleanDocOrig;
    }

    if (!numDocOrig) {
        return { numDocOrig: null, isFiscal: false, row: null };
    }

    const rMeta = await transaction.request()
        .input('tipo_orig', sql.VarChar(10), tipoDocOrig)
        .input('num_orig', sql.VarChar(20), numDocOrig)
        .query(`
            SELECT TOP 1
                @num_orig AS num_doc_orig,
                @tipo_orig AS tipo_doc_orig,
                COALESCE(NULLIF(RTRIM(dv_orig.n_control), ''), RTRIM(ISNULL(fv_orig.n_control, ''))) AS n_control_orig,
                COALESCE(fv_orig.monto_imp, dv_orig.monto_imp, 0) AS monto_imp_orig,
                COALESCE(NULLIF(RTRIM(fv_orig.co_sucu_in), ''), RTRIM(ISNULL(dv_orig.co_sucu_in, ''))) AS co_sucu_in_orig,
                COALESCE(
                    NULLIF(RTRIM(fv_orig.impfisfac), ''),
                    NULLIF(RTRIM(fv_orig.impfis), ''),
                    NULLIF(RTRIM(dv_orig.impfisfac), ''),
                    RTRIM(ISNULL(dv_orig.impfis, ''))
                ) AS impfisfac_orig
            FROM saDocumentoVenta dv_orig
            LEFT JOIN saFacturaVenta fv_orig
                ON @tipo_orig = 'FACT'
               AND fv_orig.doc_num = @num_orig
            WHERE dv_orig.co_tipo_doc = @tipo_orig
              AND dv_orig.nro_doc = @num_orig
        `);

    const row = rMeta.recordset[0] || { num_doc_orig: numDocOrig, tipo_doc_orig: tipoDocOrig };

    const fiscalSucuUpper = String(defaultFiscalSucu || '').trim().toUpperCase();
    const origSucuUpper = String(row.co_sucu_in_orig || '').trim().toUpperCase();
    const hasImpfis = Boolean(String(row.impfisfac_orig || '').trim());
    const hasMontoImp = Number(row.monto_imp_orig || 0) > 0;
    const matchesFiscalSucu = Boolean(fiscalSucuUpper && origSucuUpper && fiscalSucuUpper === origSucuUpper);

    return {
        numDocOrig: row.num_doc_orig.trim(),
        isFiscal: hasImpfis || hasMontoImp || matchesFiscalSucu,
        row
    };
}

function normalizeTaxId(raw) {
    return String(raw || '').trim().toUpperCase().replace(/[\s.-]/g, '');
}

/**
 * Parsea fechas YYYY-MM-DD al mediodía local para evitar desfases de zona horaria (UTC-4).
 */
function parseLocalNoonDate(val, fallbackDate) {
    if (!val) return fallbackDate || new Date();
    const s = String(val).trim();
    const m = s.match(/^(\d{4}-\d{2}-\d{2})/);
    if (m) {
        return new Date(`${m[1]}T12:00:00`);
    }
    const parsed = new Date(val);
    return Number.isNaN(parsed.getTime()) ? (fallbackDate || new Date()) : parsed;
}

function isPersonaNaturalCliente(cliRow) {
    if (!cliRow) return false;
    const cleanRif = normalizeTaxId(cliRow.rif);
    if (/^[JGC]\d{5,12}$/.test(cleanRif)) return false;
    if (/^[VEP]\d{5,12}$/.test(cleanRif)) return true;
    if (/^\d{5,12}$/.test(cleanRif)) return true;

    const cleanCoCli = normalizeTaxId(cliRow.co_cli);
    if (/^[JGC]\d{5,12}$/.test(cleanCoCli)) return false;
    if (/^[VEP]\d{5,12}$/.test(cleanCoCli)) return true;

    const tp = String(cliRow.tipo_per || '').trim();
    if (tp === '1' || tp === '2') return true;
    if (tp === '3' || tp === '4' || tp === '6') return false;

    if (/^\d{6,12}$/.test(cleanCoCli)) return true;
    return false;
}

function evaluateClientRetentionEligibility(cliRow) {
    const isPersonaNatural = isPersonaNaturalCliente(cliRow);
    const rawPorcEsp = Number(cliRow?.porc_esp) || 0;
    const rawContrib = Boolean(
        cliRow?.contrib === true ||
        cliRow?.contrib === 1 ||
        cliRow?.contrib === '1' ||
        String(cliRow?.contrib || '').trim().toLowerCase() === 'true'
    );
    const rawContribuE = Boolean(
        cliRow?.contribu_e === true ||
        cliRow?.contribu_e === 1 ||
        cliRow?.contribu_e === '1' ||
        String(cliRow?.contribu_e || '').trim().toLowerCase() === 'true'
    );
    const canRetainIva = !isPersonaNatural && rawContribuE && rawPorcEsp > 0;
    const canRetainIslr = !isPersonaNatural && (rawContrib || rawContribuE);
    return {
        isPersonaNatural,
        canRetainIva,
        canRetainIslr,
        contribu_e: canRetainIva,
        porc_esp: canRetainIva ? rawPorcEsp : 0
    };
}

function isFiscalDebitDocRow({ coSucuIn, montoImp, impfisfac, defaultFiscalSucu }) {
    if (Boolean(String(impfisfac || '').trim())) return true;
    if (Number(montoImp || 0) > 0) return true;
    const fiscalSucuUpper = String(defaultFiscalSucu || '').trim().toUpperCase();
    const docSucuUpper = String(coSucuIn || '').trim().toUpperCase();
    return Boolean(fiscalSucuUpper && docSucuUpper && fiscalSucuUpper === docSucuUpper);
}

/**
 * @swagger
 * tags:
 *   name: Cobros
 *   description: Gestión de Cobros y recibos de caja/banco de clientes
 */

// --- OBTENER LISTADO ---
router.get('/', async (req, res) => {
    try {
        const page = parseInt(req.query.page) || 1;
        const limit = parseInt(req.query.limit) || 12;
        const { sede, co_cli, co_ven, co_us_in, fec_d, fec_h, search } = req.query;

        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        const allData = await Promise.all(targets.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const request = pool.request();
                let whereClauses = ["1=1"];

                if (co_cli) {
                    request.input('co_cli_search', sql.VarChar, `%${co_cli}%`);
                    whereClauses.push("(c.co_cli LIKE @co_cli_search OR cl.cli_des LIKE @co_cli_search OR cl.rif LIKE @co_cli_search)");
                }
                if (search) {
                    request.input('search_all', sql.VarChar, `%${search}%`);
                    whereClauses.push("(c.cob_num LIKE @search_all OR c.co_cli LIKE @search_all OR cl.cli_des LIKE @search_all OR cl.rif LIKE @search_all)");
                }
                if (co_ven) {
                    request.input('co_ven_filter', sql.VarChar, co_ven.trim().toUpperCase());
                    whereClauses.push("LTRIM(RTRIM(c.co_ven)) = @co_ven_filter");
                }
                if (co_us_in) {
                    request.input('co_us_in_filter', sql.VarChar, co_us_in.trim().toUpperCase());
                    whereClauses.push("LTRIM(RTRIM(c.co_us_in)) = @co_us_in_filter");
                }
                if (fec_d) {
                    request.input('fec_d', sql.SmallDateTime, fec_d);
                    whereClauses.push("c.fe_us_in >= @fec_d");
                }
                if (fec_h) {
                    request.input('fec_h', sql.SmallDateTime, fec_h);
                    whereClauses.push("c.fe_us_in < DATEADD(day, 1, @fec_h)");
                }

                const whereSQL = whereClauses.join(" AND ");

                const result = await request.query(`
                    SELECT RTRIM(c.cob_num) AS cob_num, RTRIM(c.recibo) AS recibo, RTRIM(c.descrip) AS descrip,
                           RTRIM(c.co_cli) AS co_cli, RTRIM(cl.cli_des) AS cli_des,
                           c.fe_us_in AS fecha, c.anulado,
                           CASE 
                               WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND c.monto > 0 THEN c.monto
                               WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND ISNULL(c.tasa, 1) > 1 THEN 
                                   ROUND(ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), 0) / c.tasa, 2)
                               ELSE ROUND(ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), c.monto) / CASE WHEN ISNULL(c.tasa, 1) > 0 THEN c.tasa ELSE 1 END, 2)
                           END AS monto_usd,
                           CASE 
                               WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND c.monto > 0 THEN ROUND(c.monto * ISNULL(c.tasa, 1), 2)
                               WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') THEN ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), 0)
                               ELSE ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), c.monto)
                           END AS monto_bs,
                           CASE 
                               WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND c.monto > 0 THEN c.monto
                               WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND ISNULL(c.tasa, 1) > 1 THEN 
                                   ROUND(ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), 0) / c.tasa, 2)
                               ELSE ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), c.monto)
                           END AS monto,
                           RTRIM(c.co_mone) AS co_mone, 
                           CASE WHEN c.tasa <= 1.000001 THEN 
                                ISNULL((SELECT TOP 1 t.tasa_v FROM saTasa t WHERE LTRIM(RTRIM(t.co_mone)) IN ('USD', 'US$', 'US') AND CONVERT(VARCHAR(10), t.fecha, 120) <= CONVERT(VARCHAR(10), c.fecha, 120) ORDER BY t.fecha DESC), 1.0)
                           ELSE c.tasa END AS tasa,
                           RTRIM(c.co_ven) AS co_ven, RTRIM(c.co_us_in) AS co_us_in,
                           ISNULL(
                               SUBSTRING(
                                   (SELECT ', ' + RTRIM(r.co_tipo_doc) + ' ' + RTRIM(r.nro_doc) + ':' + RTRIM(ISNULL(d.co_sucu_in, '')) + ':' + CAST(ISNULL(d.monto_imp, 0) AS VARCHAR)
                                    FROM saCobroDocReng r
                                    LEFT JOIN saDocumentoVenta d ON r.co_tipo_doc = d.co_tipo_doc 
                                                                AND r.nro_doc = d.nro_doc
                                    WHERE r.cob_num = c.cob_num 
                                      AND LTRIM(RTRIM(r.co_tipo_doc)) IN ('FACT', 'NDEB', 'N/DB', 'GIRO', 'AJPA', 'AJPM', 'N/CR', 'AJNA', 'AJNM', 'ADEL')
                                    ORDER BY r.reng_num
                                    FOR XML PATH('')), 
                                   3, 
                                   200
                               ), 
                               '---'
                           ) AS documentos_asociados
                    FROM saCobro c
                    LEFT JOIN saCliente cl ON c.co_cli = cl.co_cli
                    WHERE ${whereSQL}
                    ORDER BY c.fe_us_in DESC, c.cob_num DESC
                `);

                return result.recordset.map(r => ({ ...r, sede_id: srv.id, sede_nombre: srv.name }));
            } catch (e) {
                console.error(`[COBROS] Error en sede ${srv.id}:`, e.message);
                return [];
            }
        }));

        const combined = [].concat(...allData);
        combined.sort((a, b) => new Date(b.fecha) - new Date(a.fecha));
        return paginatedResponse(res, combined, page, limit);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error al consultar Cobros.', error: error.message });
    }
});

// --- OBTENER FACTURAS PENDIENTES CON SALDO ---
router.get('/facturas/pendientes', async (req, res) => {
    try {
        const { search, sede } = req.query;
        const page = parseInt(req.query.page) || 1;
        const limit = parseInt(req.query.limit) || 50;

        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        const allData = await Promise.all(targets.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const request = pool.request();
                let whereClauses = [
                    "d.saldo > 0",
                    "d.anulado = 0",
                    "RTRIM(d.co_tipo_doc) IN ('FACT', 'NDEB', 'N/DB', 'GIRO', 'AJPA', 'AJPM', 'N/CR', 'AJNA', 'AJNM', 'ADEL')"
                ];

                if (search) {
                    request.input('search', sql.VarChar, `%${search.trim()}%`);
                    whereClauses.push(`(
                        d.nro_doc LIKE @search 
                        OR d.co_cli LIKE @search 
                        OR c.cli_des LIKE @search 
                        OR c.rif LIKE @search
                    )`);
                }

                const whereSQL = whereClauses.join(" AND ");
                const result = await request.query(`
                    SELECT TOP 100 
                           RTRIM(d.co_tipo_doc) AS co_tipo_doc, 
                           RTRIM(d.nro_doc) AS nro_doc, 
                           d.fec_emis, d.fec_venc, 
                           d.total_neto, d.total_bruto, d.saldo, d.monto_imp, d.porc_imp,
                           RTRIM(d.co_mone) AS co_mone,
                           CASE WHEN d.tasa <= 1.000001 THEN 
                                 ISNULL((SELECT TOP 1 t.tasa_v FROM saTasa t WHERE LTRIM(RTRIM(t.co_mone)) IN ('USD', 'US$', 'US') AND CONVERT(VARCHAR(10), t.fecha, 120) <= CONVERT(VARCHAR(10), d.fec_emis, 120) ORDER BY t.fecha DESC), 1.0)
                           ELSE d.tasa END AS tasa,
                           RTRIM(d.n_control) AS n_control,
                           RTRIM(ISNULL(d.co_sucu_in, '')) AS co_sucu_in,
                           RTRIM(ISNULL(d.doc_orig, '')) AS doc_orig,
                           RTRIM(ISNULL(d.nro_orig, '')) AS nro_orig,
                           COALESCE(NULLIF(RTRIM(f.impfisfac), ''), NULLIF(RTRIM(f.impfis), ''), NULLIF(RTRIM(d.impfisfac), ''), RTRIM(ISNULL(d.impfis, ''))) AS impfisfac,
                           orig_doc.num_doc_orig,
                           orig_doc.tipo_doc_orig,
                           orig_meta.n_control_orig,
                           orig_meta.monto_imp_orig,
                           orig_meta.co_sucu_in_orig,
                           orig_meta.impfisfac_orig,
                           d.rowguid,
                           RTRIM(d.co_cli) AS co_cli,
                           RTRIM(c.cli_des) AS cli_des,
                           RTRIM(c.rif) AS rif,
                           RTRIM(ISNULL(c.tipo_per, '')) AS tipo_per,
                           c.contrib, c.contribu_e, c.porc_esp, c.co_ven,
                           RTRIM(f.co_us_in) AS co_us_in,
                           ISNULL(CASE WHEN RTRIM(d.co_tipo_doc) = 'FACT' THEN f.otros1 ELSE d.otros1 END, 0) AS otros1,
                           ISNULL(CASE WHEN RTRIM(d.co_tipo_doc) = 'FACT' THEN (
                               SELECT SUM(r.reng_neto)
                               FROM saFacturaVentaReng r
                               WHERE r.doc_num = d.nro_doc
                                 AND LTRIM(RTRIM(r.co_art)) LIKE '09%'
                           ) ELSE 0 END, 0) AS base_islr_default,
                           ISNULL((SELECT SUM(
                                       CASE WHEN ISNULL(cdr.monto_retencion_iva, 0) > 0 THEN cdr.monto_retencion_iva
                                            ELSE ISNULL(r2_tot.mont_ret, 0)
                                       END)
                                   FROM saCobroDocReng cdr 
                                   INNER JOIN saCobro cb ON cdr.cob_num = cb.cob_num
                                   OUTER APPLY (
                                       SELECT SUM(r2.mont_cob) AS mont_ret
                                       FROM saCobroDocReng r2
                                       WHERE r2.cob_num = cb.cob_num
                                         AND r2.rowguid_reng_ori = cdr.rowguid
                                         AND UPPER(RTRIM(r2.co_tipo_doc)) IN ('IVAN', 'IVAP')
                                   ) r2_tot
                                   WHERE cb.anulado = 0 
                                     AND cdr.co_tipo_doc = d.co_tipo_doc 
                                     AND cdr.nro_doc = d.nro_doc), 0) AS ya_reten_iva_bs,
                           ISNULL((SELECT SUM(cdr.monto_retencion) 
                                   FROM saCobroDocReng cdr 
                                   INNER JOIN saCobro cb ON cdr.cob_num = cb.cob_num 
                                   WHERE cb.anulado = 0 
                                     AND cdr.co_tipo_doc = d.co_tipo_doc 
                                     AND cdr.nro_doc = d.nro_doc), 0) AS ya_reten_islr_bs,
                           COALESCE(
                               (SELECT TOP 1 NULLIF(RTRIM(ri.num_comprobante), '')
                                FROM saCobroDocReng cdr
                                INNER JOIN saCobro cb ON cdr.cob_num = cb.cob_num
                                LEFT JOIN saCobroDocReng cdr_ret ON cdr_ret.cob_num = cb.cob_num AND cdr_ret.rowguid_reng_ori = cdr.rowguid AND UPPER(RTRIM(cdr_ret.co_tipo_doc)) IN ('IVAN', 'IVAP')
                                INNER JOIN saCobroRetenIvaReng ri ON (ri.rowguid_reng_cob = cdr.rowguid OR (cdr_ret.rowguid IS NOT NULL AND ri.rowguid_reng_cob = cdr_ret.rowguid))
                                WHERE cb.anulado = 0
                                  AND cdr.co_tipo_doc = d.co_tipo_doc
                                  AND cdr.nro_doc = d.nro_doc
                                  AND NULLIF(RTRIM(ri.num_comprobante), '') IS NOT NULL),
                               (SELECT TOP 1 COALESCE(NULLIF(RTRIM(dv.num_comprobante), ''), RTRIM(dv.nro_doc), '') 
                                FROM saCobroDocReng cdr 
                                INNER JOIN saCobro cb ON cdr.cob_num = cb.cob_num 
                                LEFT JOIN saCobroDocReng cdr_ret ON cdr_ret.cob_num = cb.cob_num AND cdr_ret.rowguid_reng_ori = cdr.rowguid AND UPPER(RTRIM(cdr_ret.co_tipo_doc)) IN ('IVAN', 'IVAP')
                                INNER JOIN saDocumentoVenta dv ON dv.doc_orig = 'COBRO'
                                   AND dv.nro_orig = cb.cob_num
                                   AND UPPER(RTRIM(dv.co_tipo_doc)) IN ('IVAN', 'IVAP')
                                   AND (cdr_ret.nro_doc IS NULL OR dv.nro_doc = cdr_ret.nro_doc)
                                WHERE cb.anulado = 0 
                                  AND cdr.co_tipo_doc = d.co_tipo_doc 
                                  AND cdr.nro_doc = d.nro_doc),
                               ''
                           ) AS nro_comp_iva,
                           ISNULL((SELECT TOP 1 COALESCE(NULLIF(RTRIM(dv.num_comprobante), ''), RTRIM(dv.nro_doc), '') 
                                   FROM saCobroDocReng cdr 
                                   INNER JOIN saCobro cb ON cdr.cob_num = cb.cob_num 
                                   INNER JOIN saDocumentoVenta dv ON dv.doc_orig = 'COBRO' AND dv.nro_orig = cb.cob_num AND UPPER(RTRIM(dv.co_tipo_doc)) = 'ISLR' 
                                   WHERE cb.anulado = 0 
                                     AND cdr.co_tipo_doc = d.co_tipo_doc 
                                     AND cdr.nro_doc = d.nro_doc), '') AS nro_comp_islr
                    FROM saDocumentoVenta d
                    INNER JOIN saCliente c ON d.co_cli = c.co_cli
                    LEFT JOIN saFacturaVenta f ON d.co_tipo_doc = 'FACT' AND f.doc_num = d.nro_doc
                    OUTER APPLY (
                        SELECT TOP 1
                            LTRIM(RTRIM(r_orig.num_doc)) AS num_doc_orig,
                            ISNULL(NULLIF(LTRIM(RTRIM(r_orig.tipo_doc)), ''), 'FACT') AS tipo_doc_orig
                        FROM saDevolucionCliente dc
                        INNER JOIN saDevolucionClienteReng r_orig ON dc.doc_num = r_orig.doc_num
                        WHERE UPPER(RTRIM(d.co_tipo_doc)) IN ('N/CR', 'NCR')
                          AND dc.anulado = 0
                          AND (
                              (UPPER(RTRIM(d.doc_orig)) = 'DEVO' AND dc.doc_num = d.nro_orig)
                              OR dc.nro_doc = d.nro_doc
                          )
                          AND NULLIF(LTRIM(RTRIM(r_orig.num_doc)), '') IS NOT NULL
                        ORDER BY r_orig.reng_num ASC
                    ) devo_orig
                    OUTER APPLY (
                        SELECT
                            COALESCE(
                                devo_orig.num_doc_orig,
                                CASE WHEN UPPER(RTRIM(d.co_tipo_doc)) IN ('N/CR', 'NCR')
                                      AND UPPER(RTRIM(d.doc_orig)) IN ('FACT', 'N/DB', 'NDEB')
                                     THEN NULLIF(LTRIM(RTRIM(d.nro_orig)), '')
                                     ELSE NULL
                                END
                            ) AS num_doc_orig,
                            COALESCE(
                                devo_orig.tipo_doc_orig,
                                CASE WHEN UPPER(RTRIM(d.co_tipo_doc)) IN ('N/CR', 'NCR')
                                      AND UPPER(RTRIM(d.doc_orig)) IN ('FACT', 'N/DB', 'NDEB')
                                     THEN NULLIF(LTRIM(RTRIM(d.doc_orig)), '')
                                     ELSE NULL
                                END
                            ) AS tipo_doc_orig
                    ) orig_doc
                    OUTER APPLY (
                        SELECT TOP 1
                            COALESCE(NULLIF(RTRIM(dv_orig.n_control), ''), RTRIM(ISNULL(fv_orig.n_control, ''))) AS n_control_orig,
                            COALESCE(fv_orig.monto_imp, dv_orig.monto_imp, 0) AS monto_imp_orig,
                            COALESCE(NULLIF(RTRIM(fv_orig.co_sucu_in), ''), RTRIM(ISNULL(dv_orig.co_sucu_in, ''))) AS co_sucu_in_orig,
                            COALESCE(
                                NULLIF(RTRIM(fv_orig.impfisfac), ''),
                                NULLIF(RTRIM(fv_orig.impfis), ''),
                                NULLIF(RTRIM(dv_orig.impfisfac), ''),
                                RTRIM(ISNULL(dv_orig.impfis, ''))
                            ) AS impfisfac_orig
                        FROM saDocumentoVenta dv_orig
                        LEFT JOIN saFacturaVenta fv_orig
                            ON orig_doc.tipo_doc_orig = 'FACT'
                           AND fv_orig.doc_num = orig_doc.num_doc_orig
                        WHERE orig_doc.num_doc_orig IS NOT NULL
                          AND dv_orig.co_tipo_doc = orig_doc.tipo_doc_orig
                          AND dv_orig.nro_doc = orig_doc.num_doc_orig
                    ) orig_meta
                    WHERE ${whereSQL}
                    ORDER BY d.fec_emis DESC
                `);;

                return result.recordset.map(r => {
                    const elig = evaluateClientRetentionEligibility(r);
                    return {
                        ...r,
                        contribu_e: elig.contribu_e,
                        porc_esp: elig.porc_esp,
                        es_persona_natural: elig.isPersonaNatural,
                        sede_id: srv.id,
                        sede_nombre: srv.name
                    };
                });
            } catch (e) {
                console.error(`[PENDIENTES] Error en sede ${srv.id}:`, e.message);
                return [];
            }
        }));

        const combined = [].concat(...allData);
        combined.sort((a, b) => new Date(b.fec_emis) - new Date(a.fec_emis));

        // Paginar
        const start = (page - 1) * limit;
        const paginated = combined.slice(start, start + limit);

        res.status(200).json({
            success: true,
            count: combined.length,
            data: paginated
        });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error al consultar facturas pendientes.', error: error.message });
    }
});

// --- LISTAR ANTICIPOS DE CLIENTES (AJNM) ---
router.get('/anticipos', async (req, res) => {
    try {
        const page = parseInt(req.query.page) || 1;
        const limit = parseInt(req.query.limit) || 15;
        const { sede, search, co_cli, co_us_in, fec_d, fec_h, estado = 'disponibles' } = req.query;

        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        const allData = await Promise.all(targets.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const request = pool.request();
                const whereClauses = ["LTRIM(RTRIM(d.co_tipo_doc)) = 'AJNM'"];

                const estadoNorm = String(estado || 'disponibles').trim().toLowerCase();
                if (estadoNorm === 'disponibles') {
                    whereClauses.push('d.anulado = 0 AND d.saldo > 0.01');
                } else if (estadoNorm === 'aplicados') {
                    whereClauses.push('d.anulado = 0 AND d.saldo <= 0.01');
                } else if (estadoNorm === 'anulados') {
                    whereClauses.push('d.anulado = 1');
                }

                if (co_cli) {
                    request.input('co_cli_filter', sql.VarChar, String(co_cli).trim());
                    whereClauses.push('LTRIM(RTRIM(d.co_cli)) = @co_cli_filter');
                }

                if (co_us_in) {
                    request.input('co_us_in_filter', sql.VarChar, String(co_us_in).trim().toUpperCase());
                    whereClauses.push('LTRIM(RTRIM(d.co_us_in)) = @co_us_in_filter');
                }

                if (fec_d) {
                    request.input('fec_d', sql.SmallDateTime, fec_d);
                    whereClauses.push('d.fe_us_in >= @fec_d');
                }

                if (fec_h) {
                    request.input('fec_h', sql.SmallDateTime, fec_h);
                    whereClauses.push('d.fe_us_in < DATEADD(day, 1, @fec_h)');
                }

                if (search) {
                    request.input('search_adv', sql.VarChar, `%${String(search).trim()}%`);
                    whereClauses.push(`(
                        d.nro_doc LIKE @search_adv
                        OR d.co_cli LIKE @search_adv
                        OR cl.cli_des LIKE @search_adv
                        OR cl.rif LIKE @search_adv
                        OR d.nro_orig LIKE @search_adv
                        OR d.observa LIKE @search_adv
                    )`);
                }

                const result = await request.query(`
                    SELECT RTRIM(d.co_tipo_doc) AS co_tipo_doc,
                           RTRIM(d.nro_doc) AS nro_doc,
                           RTRIM(d.co_cli) AS co_cli,
                           RTRIM(ISNULL(cl.cli_des, '')) AS cli_des,
                           RTRIM(ISNULL(cl.rif, '')) AS rif,
                           d.fec_emis,
                           d.fe_us_in,
                           RTRIM(d.co_mone) AS co_mone,
                           eff.tasa AS tasa,
                           d.total_neto,
                           d.saldo,
                           ROUND(d.total_neto / CASE WHEN eff.tasa > 0 THEN eff.tasa ELSE 1 END, 2) AS total_usd,
                           ROUND(d.saldo / CASE WHEN eff.tasa > 0 THEN eff.tasa ELSE 1 END, 2) AS saldo_usd,
                           RTRIM(ISNULL(d.observa, '')) AS observa,
                           d.anulado,
                           RTRIM(ISNULL(d.doc_orig, '')) AS doc_orig,
                           RTRIM(ISNULL(d.nro_orig, '')) AS nro_orig,
                           RTRIM(ISNULL(d.co_us_in, '')) AS co_us_in,
                           (
                               SELECT TOP 1 RTRIM(tp.mov_num_b)
                               FROM saCobroTPReng tp
                               WHERE LTRIM(RTRIM(ISNULL(d.doc_orig, ''))) IN ('', 'COBRO', 'COB', 'COBR')
                                 AND NULLIF(LTRIM(RTRIM(ISNULL(d.nro_orig, ''))), '') IS NOT NULL
                                 AND LTRIM(RTRIM(tp.cob_num)) = LTRIM(RTRIM(d.nro_orig))
                                 AND NULLIF(LTRIM(RTRIM(tp.mov_num_b)), '') IS NOT NULL
                               ORDER BY tp.reng_num
                           ) AS mov_num_b,
                           (
                               SELECT TOP 1 RTRIM(tp.mov_num_c)
                               FROM saCobroTPReng tp
                               WHERE LTRIM(RTRIM(ISNULL(d.doc_orig, ''))) IN ('', 'COBRO', 'COB', 'COBR')
                                 AND NULLIF(LTRIM(RTRIM(ISNULL(d.nro_orig, ''))), '') IS NOT NULL
                                 AND LTRIM(RTRIM(tp.cob_num)) = LTRIM(RTRIM(d.nro_orig))
                                 AND NULLIF(LTRIM(RTRIM(tp.mov_num_c)), '') IS NOT NULL
                               ORDER BY tp.reng_num
                           ) AS mov_num_c,
                           (
                               SELECT TOP 1 RTRIM(tp.cod_cta)
                               FROM saCobroTPReng tp
                               WHERE LTRIM(RTRIM(ISNULL(d.doc_orig, ''))) IN ('', 'COBRO', 'COB', 'COBR')
                                 AND NULLIF(LTRIM(RTRIM(ISNULL(d.nro_orig, ''))), '') IS NOT NULL
                                 AND LTRIM(RTRIM(tp.cob_num)) = LTRIM(RTRIM(d.nro_orig))
                                 AND NULLIF(LTRIM(RTRIM(tp.cod_cta)), '') IS NOT NULL
                               ORDER BY tp.reng_num
                           ) AS cod_cta,
                           (
                               SELECT TOP 1 RTRIM(tp.cod_caja)
                               FROM saCobroTPReng tp
                               WHERE LTRIM(RTRIM(ISNULL(d.doc_orig, ''))) IN ('', 'COBRO', 'COB', 'COBR')
                                 AND NULLIF(LTRIM(RTRIM(ISNULL(d.nro_orig, ''))), '') IS NOT NULL
                                 AND LTRIM(RTRIM(tp.cob_num)) = LTRIM(RTRIM(d.nro_orig))
                                 AND NULLIF(LTRIM(RTRIM(tp.cod_caja)), '') IS NOT NULL
                               ORDER BY tp.reng_num
                           ) AS cod_caja,
                           (
                               SELECT TOP 1 RTRIM(tp.forma_pag)
                               FROM saCobroTPReng tp
                               WHERE LTRIM(RTRIM(ISNULL(d.doc_orig, ''))) IN ('', 'COBRO', 'COB', 'COBR')
                                 AND NULLIF(LTRIM(RTRIM(ISNULL(d.nro_orig, ''))), '') IS NOT NULL
                                 AND LTRIM(RTRIM(tp.cob_num)) = LTRIM(RTRIM(d.nro_orig))
                               ORDER BY tp.reng_num
                           ) AS forma_pag,
                           CASE
                               WHEN LTRIM(RTRIM(ISNULL(d.doc_orig, ''))) IN ('', 'COBRO', 'COB', 'COBR')
                                AND NULLIF(LTRIM(RTRIM(ISNULL(d.nro_orig, ''))), '') IS NOT NULL
                                AND EXISTS (
                                    SELECT 1 FROM saCobro c
                                    WHERE LTRIM(RTRIM(c.cob_num)) = LTRIM(RTRIM(d.nro_orig))
                                )
                                AND NOT EXISTS (
                                    SELECT 1 FROM saCobroDocReng r
                                    WHERE LTRIM(RTRIM(r.cob_num)) = LTRIM(RTRIM(d.nro_orig))
                                      AND LTRIM(RTRIM(r.co_tipo_doc)) NOT IN ('AJNM', 'ADEL')
                                )
                               THEN CAST(1 AS BIT)
                               ELSE CAST(0 AS BIT)
                           END AS is_direct_advance
                    FROM saDocumentoVenta d
                    LEFT JOIN saCliente cl ON d.co_cli = cl.co_cli
                    CROSS APPLY (
                        SELECT CASE
                            WHEN ISNULL(d.tasa, 0) > 1.000001 THEN d.tasa
                            ELSE ISNULL(
                                (
                                    SELECT TOP 1 t.tasa_v
                                    FROM saTasa t
                                    WHERE LTRIM(RTRIM(t.co_mone)) IN ('USD', 'US$', 'US')
                                      AND CONVERT(VARCHAR(10), t.fecha, 120) <= CONVERT(VARCHAR(10), d.fec_emis, 120)
                                    ORDER BY t.fecha DESC
                                ),
                                1.0
                            )
                        END AS tasa
                    ) eff
                    WHERE ${whereClauses.join(' AND ')}
                    ORDER BY d.fe_us_in DESC, d.nro_doc DESC
                `);

                return result.recordset.map(r => ({
                    ...r,
                    sede_id: srv.id,
                    sede_nombre: srv.name
                }));
            } catch (e) {
                console.error(`[COBROS-ANTICIPOS] Error en sede ${srv.id}:`, e.message);
                return [];
            }
        }));

        const combined = [].concat(...allData);
        combined.sort((a, b) => new Date(b.fe_us_in || b.fec_emis) - new Date(a.fe_us_in || a.fec_emis));
        return paginatedResponse(res, combined, page, limit);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error al consultar anticipos.', error: error.message });
    }
});

// --- OBTENER DETALLE ---
router.get('/:cob_num', async (req, res) => {
    try {
        const { cob_num } = req.params;
        const { sede } = req.query;
        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        if (targets.length === 0)
            return res.status(404).json({ success: false, message: `Sede "${sede}" no encontrada.` });

        const results = await Promise.all(targets.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);

                const [resEnc, resReng, resTP, resIva, resIslr] = await Promise.all([
                    pool.request().input('cob_num', sql.VarChar, cob_num).query(`
                        SELECT RTRIM(c.cob_num) AS cob_num, RTRIM(c.recibo) AS recibo, RTRIM(c.descrip) AS descrip,
                               RTRIM(c.co_cli) AS co_cli, RTRIM(cl.cli_des) AS cli_des, RTRIM(cl.rif) AS rif,
                               RTRIM(ISNULL(cl.tipo_per, '')) AS tipo_per, cl.contrib,
                               ISNULL(cl.porc_esp, 0) AS porc_esp, cl.contribu_e,
                               c.fe_us_in AS fecha, c.anulado,
                               CASE 
                                   WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND c.monto > 0 THEN c.monto
                                   WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND ISNULL(c.tasa, 1) > 1 THEN 
                                       ROUND(ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), 0) / c.tasa, 2)
                                   ELSE ROUND(ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), c.monto) / CASE WHEN ISNULL(c.tasa, 1) > 0 THEN c.tasa ELSE 1 END, 2)
                               END AS monto_usd,
                               CASE 
                                   WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND c.monto > 0 THEN ROUND(c.monto * ISNULL(c.tasa, 1), 2)
                                   WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') THEN ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), 0)
                                   ELSE ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), c.monto)
                               END AS monto_bs,
                               CASE 
                                   WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND c.monto > 0 THEN c.monto
                                   WHEN RTRIM(c.co_mone) IN ('USD', 'US$', 'US') AND ISNULL(c.tasa, 1) > 1 THEN 
                                       ROUND(ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), 0) / c.tasa, 2)
                                   ELSE ISNULL((SELECT SUM(mont_doc) FROM saCobroTPReng WHERE cob_num = c.cob_num), c.monto)
                               END AS monto,
                               RTRIM(c.co_mone) AS co_mone, 
                               CASE WHEN c.tasa <= 1.000001 THEN 
                                    ISNULL((SELECT TOP 1 t.tasa_v FROM saTasa t WHERE LTRIM(RTRIM(t.co_mone)) IN ('USD', 'US$', 'US') AND CONVERT(VARCHAR(10), t.fecha, 120) <= CONVERT(VARCHAR(10), c.fecha, 120) ORDER BY t.fecha DESC), 1.0)
                               ELSE c.tasa END AS tasa,
                               RTRIM(c.co_ven) AS co_ven, RTRIM(v.ven_des) AS ven_des,
                               RTRIM(c.co_us_in) AS co_us_in
                        FROM saCobro c
                        LEFT JOIN saCliente cl ON c.co_cli = cl.co_cli
                        LEFT JOIN saVendedor v ON c.co_ven = v.co_ven
                        WHERE LTRIM(RTRIM(c.cob_num)) = LTRIM(RTRIM(@cob_num))
                    `),
                    pool.request().input('cob_num', sql.VarChar, cob_num).query(`
                        SELECT r.reng_num, RTRIM(r.co_tipo_doc) AS co_tipo_doc, RTRIM(r.nro_doc) AS nro_doc,
                               CASE
                                   WHEN UPPER(LTRIM(RTRIM(r.co_tipo_doc))) IN ('AJNM', 'ADEL')
                                    AND UPPER(LTRIM(RTRIM(ISNULL(d.doc_orig, '')))) IN ('COBRO', 'COB')
                                    AND LTRIM(RTRIM(ISNULL(d.nro_orig, ''))) = LTRIM(RTRIM(r.cob_num))
                                    AND r.mont_cob = 0
                                   THEN ISNULL(d.total_neto, 0)
                                   ELSE r.mont_cob
                               END AS mont_cob,
                               r.monto_retencion_iva, r.monto_retencion,
                               r.rowguid, r.rowguid_reng_ori,
                               ISNULL(d.otros1, 0) AS otros1,
                               ISNULL(d.monto_imp, 0) AS monto_imp,
                               ISNULL(d.total_neto, 0) AS total_neto,
                               RTRIM(ISNULL(d.n_control, '')) AS n_control,
                               RTRIM(d.doc_orig) AS doc_orig,
                               RTRIM(d.nro_orig) AS nro_orig,
                               ISNULL(RTRIM(d.co_sucu_in), RTRIM(r.co_sucu_in)) AS co_sucu_in,
                               COALESCE(NULLIF(RTRIM(d.impfisfac), ''), RTRIM(ISNULL(d.impfis, ''))) AS impfis,
                               orig_doc.num_doc_orig,
                               orig_doc.tipo_doc_orig,
                               orig_meta.n_control_orig,
                               orig_meta.monto_imp_orig,
                               orig_meta.co_sucu_in_orig,
                               orig_meta.impfisfac_orig
                        FROM saCobroDocReng r
                        LEFT JOIN saDocumentoVenta d ON d.co_tipo_doc = r.co_tipo_doc 
                                                    AND d.nro_doc = r.nro_doc
                        OUTER APPLY (
                            SELECT TOP 1
                                LTRIM(RTRIM(r_orig.num_doc)) AS num_doc_orig,
                                ISNULL(NULLIF(LTRIM(RTRIM(r_orig.tipo_doc)), ''), 'FACT') AS tipo_doc_orig
                            FROM saDevolucionCliente dc
                            INNER JOIN saDevolucionClienteReng r_orig ON dc.doc_num = r_orig.doc_num
                            WHERE UPPER(RTRIM(r.co_tipo_doc)) IN ('N/CR', 'NCR')
                              AND dc.anulado = 0
                              AND (
                                  (UPPER(RTRIM(d.doc_orig)) = 'DEVO' AND dc.doc_num = d.nro_orig)
                                  OR dc.nro_doc = r.nro_doc
                              )
                              AND NULLIF(LTRIM(RTRIM(r_orig.num_doc)), '') IS NOT NULL
                            ORDER BY r_orig.reng_num ASC
                        ) devo_orig
                        OUTER APPLY (
                            SELECT
                                COALESCE(
                                    devo_orig.num_doc_orig,
                                    CASE WHEN UPPER(RTRIM(r.co_tipo_doc)) IN ('N/CR', 'NCR')
                                          AND UPPER(RTRIM(d.doc_orig)) IN ('FACT', 'N/DB', 'NDEB')
                                         THEN NULLIF(LTRIM(RTRIM(d.nro_orig)), '')
                                         ELSE NULL
                                    END
                                ) AS num_doc_orig,
                                COALESCE(
                                    devo_orig.tipo_doc_orig,
                                    CASE WHEN UPPER(RTRIM(r.co_tipo_doc)) IN ('N/CR', 'NCR')
                                          AND UPPER(RTRIM(d.doc_orig)) IN ('FACT', 'N/DB', 'NDEB')
                                         THEN NULLIF(LTRIM(RTRIM(d.doc_orig)), '')
                                         ELSE NULL
                                    END
                                ) AS tipo_doc_orig
                        ) orig_doc
                        OUTER APPLY (
                            SELECT TOP 1
                                COALESCE(NULLIF(RTRIM(dv_orig.n_control), ''), RTRIM(ISNULL(fv_orig.n_control, ''))) AS n_control_orig,
                                COALESCE(fv_orig.monto_imp, dv_orig.monto_imp, 0) AS monto_imp_orig,
                                COALESCE(NULLIF(RTRIM(fv_orig.co_sucu_in), ''), RTRIM(ISNULL(dv_orig.co_sucu_in, ''))) AS co_sucu_in_orig,
                                COALESCE(
                                    NULLIF(RTRIM(fv_orig.impfisfac), ''),
                                    NULLIF(RTRIM(fv_orig.impfis), ''),
                                    NULLIF(RTRIM(dv_orig.impfisfac), ''),
                                    RTRIM(ISNULL(dv_orig.impfis, ''))
                                ) AS impfisfac_orig
                            FROM saDocumentoVenta dv_orig
                            LEFT JOIN saFacturaVenta fv_orig
                                ON orig_doc.tipo_doc_orig = 'FACT'
                               AND fv_orig.doc_num = orig_doc.num_doc_orig
                            WHERE orig_doc.num_doc_orig IS NOT NULL
                              AND dv_orig.co_tipo_doc = orig_doc.tipo_doc_orig
                              AND dv_orig.nro_doc = orig_doc.num_doc_orig
                        ) orig_meta
                        WHERE LTRIM(RTRIM(r.cob_num)) = LTRIM(RTRIM(@cob_num))
                        ORDER BY r.reng_num
                    `),
                    pool.request().input('cob_num', sql.VarChar, cob_num).query(`
                        SELECT tp.reng_num, RTRIM(tp.forma_pag) AS forma_pag, tp.mont_doc,
                               RTRIM(tp.cod_caja) AS cod_caja, RTRIM(cj.descrip) AS caja_des,
                               RTRIM(tp.cod_cta) AS cod_cta, RTRIM(cb.num_cta) AS cta_des,
                               RTRIM(tp.co_ban) AS co_ban, RTRIM(b.des_ban) AS ban_des,
                               RTRIM(tp.co_tar) AS co_tar, RTRIM(t.des_tar) AS tar_des,
                               RTRIM(tp.num_doc) AS num_doc, tp.fecha_che,
                               RTRIM(tp.mov_num_c) AS mov_num_c, RTRIM(tp.mov_num_b) AS mov_num_b
                        FROM saCobroTPReng tp
                        LEFT JOIN saCaja cj ON tp.cod_caja = cj.cod_caja
                        LEFT JOIN saCuentaBancaria cb ON tp.cod_cta = cb.cod_cta
                        LEFT JOIN saBanco b ON tp.co_ban = b.co_ban
                        LEFT JOIN saTarjetaCredito t ON tp.co_tar = t.co_tar
                        WHERE LTRIM(RTRIM(tp.cob_num)) = LTRIM(RTRIM(@cob_num))
                        ORDER BY tp.reng_num
                    `),
                    pool.request().input('cob_num', sql.VarChar, cob_num).query(`
                        SELECT ri.reng_num,
                               CASE 
                                   WHEN UPPER(LTRIM(RTRIM(cdr.co_tipo_doc))) IN ('IVAN', 'IVAP') AND cdr_ori.rowguid IS NOT NULL
                                   THEN cdr_ori.rowguid
                                   ELSE cdr.rowguid
                               END AS rowguid_reng_cob,
                               RTRIM(ri.num_comprobante) AS num_comprobante,
                               ri.monto_documento, ri.base_imponible, ri.monto_ret_imp, ri.alicuota,
                               RTRIM(ri.tipo_documento) AS tipo_documento,
                               RTRIM(ri.numero_documento) AS numero_documento,
                               RTRIM(ri.numero_control_documento) AS numero_control_documento,
                               CASE 
                                   WHEN NULLIF(RTRIM(ri.numero_documento_afectado), '0') IS NOT NULL AND RTRIM(ri.numero_documento_afectado) <> '' 
                                   THEN RTRIM(ri.numero_documento_afectado)
                                   WHEN UPPER(LTRIM(RTRIM(cdr.co_tipo_doc))) IN ('IVAN', 'IVAP') AND cdr_ori.nro_doc IS NOT NULL
                                   THEN RTRIM(cdr_ori.nro_doc)
                                   ELSE RTRIM(cdr.nro_doc)
                               END AS numero_documento_afectado,
                               CASE 
                                   WHEN UPPER(LTRIM(RTRIM(cdr.co_tipo_doc))) IN ('IVAN', 'IVAP') AND cdr_ori.nro_doc IS NOT NULL
                                   THEN RTRIM(cdr_ori.nro_doc)
                                   ELSE RTRIM(cdr.nro_doc)
                               END AS nro_doc
                        FROM saCobroRetenIvaReng ri
                        INNER JOIN saCobroDocReng cdr ON ri.rowguid_reng_cob = cdr.rowguid
                        LEFT JOIN saCobroDocReng cdr_ori ON cdr.rowguid_reng_ori = cdr_ori.rowguid
                        WHERE LTRIM(RTRIM(cdr.cob_num)) = LTRIM(RTRIM(@cob_num))
                        UNION ALL
                        SELECT r.reng_num, r.rowguid_reng_ori AS rowguid_reng_cob, RTRIM(d.num_comprobante) AS num_comprobante,
                               orig.total_bruto AS monto_documento, 
                               orig.total_bruto - orig.otros1 AS base_imponible, 
                               d.total_neto AS monto_ret_imp, 
                               orig.porc_imp AS alicuota,
                               RTRIM(SUBSTRING(ISNULL(cdr.co_tipo_doc, 'FACT'), 1, 4)) AS tipo_documento,
                               RTRIM(cdr.nro_doc) AS numero_documento,
                               RTRIM(ISNULL(orig.n_control, cdr.nro_doc)) AS numero_control_documento,
                               RTRIM(cdr.nro_doc) AS numero_documento_afectado,
                               RTRIM(cdr.nro_doc) AS nro_doc
                        FROM saCobroDocReng r
                        INNER JOIN saDocumentoVenta d ON LTRIM(RTRIM(r.co_tipo_doc)) = LTRIM(RTRIM(d.co_tipo_doc)) 
                                                    AND LTRIM(RTRIM(r.nro_doc)) = LTRIM(RTRIM(d.nro_doc))
                        LEFT JOIN saCobroDocReng cdr ON r.rowguid_reng_ori = cdr.rowguid
                        LEFT JOIN saDocumentoVenta orig ON LTRIM(RTRIM(cdr.co_tipo_doc)) = LTRIM(RTRIM(orig.co_tipo_doc)) 
                                                       AND LTRIM(RTRIM(cdr.nro_doc)) = LTRIM(RTRIM(orig.nro_doc))
                        WHERE LTRIM(RTRIM(r.cob_num)) = LTRIM(RTRIM(@cob_num))
                          AND UPPER(LTRIM(RTRIM(r.co_tipo_doc))) IN ('IVAN', 'IVAP')
                          AND NOT EXISTS (
                              SELECT 1 FROM saCobroRetenIvaReng ri2
                              INNER JOIN saCobroDocReng cdr2 ON ri2.rowguid_reng_cob = cdr2.rowguid
                              WHERE LTRIM(RTRIM(cdr2.cob_num)) = LTRIM(RTRIM(@cob_num))
                          )
                    `),
                    pool.request().input('cob_num', sql.VarChar, cob_num).query(`
                        SELECT rn.reng_num, rn.rowguid_reng_cob, RTRIM(rn.co_islr) AS co_islr,
                               rn.monto, rn.monto_reten, rn.monto_obj, rn.porc_retn,
                               RTRIM(cdr.nro_doc) AS nro_doc
                        FROM saCobroRentenReng rn
                        INNER JOIN saCobroDocReng cdr ON rn.rowguid_reng_cob = cdr.rowguid
                        WHERE LTRIM(RTRIM(cdr.cob_num)) = LTRIM(RTRIM(@cob_num))
                        UNION ALL
                        SELECT r.reng_num, r.rowguid_reng_ori AS rowguid_reng_cob, '001' AS co_islr,
                               orig.total_bruto AS monto, 
                               d.total_neto AS monto_reten, 
                               orig.total_bruto - orig.otros1 AS monto_obj,
                               CASE WHEN orig.total_bruto - orig.otros1 > 0 THEN ROUND((d.total_neto / (orig.total_bruto - orig.otros1)) * 100, 2) ELSE 2.00 END AS porc_retn,
                               RTRIM(cdr.nro_doc) AS nro_doc
                        FROM saCobroDocReng r
                        INNER JOIN saDocumentoVenta d ON LTRIM(RTRIM(r.co_tipo_doc)) = LTRIM(RTRIM(d.co_tipo_doc)) 
                                                    AND LTRIM(RTRIM(r.nro_doc)) = LTRIM(RTRIM(d.nro_doc))
                        LEFT JOIN saCobroDocReng cdr ON r.rowguid_reng_ori = cdr.rowguid
                        LEFT JOIN saDocumentoVenta orig ON LTRIM(RTRIM(cdr.co_tipo_doc)) = LTRIM(RTRIM(orig.co_tipo_doc)) 
                                                       AND LTRIM(RTRIM(cdr.nro_doc)) = LTRIM(RTRIM(orig.nro_doc))
                        WHERE LTRIM(RTRIM(r.cob_num)) = LTRIM(RTRIM(@cob_num))
                          AND LTRIM(RTRIM(r.co_tipo_doc)) = 'ISLR'
                          AND NOT EXISTS (
                              SELECT 1 FROM saCobroRentenReng rn2
                              INNER JOIN saCobroDocReng cdr2 ON rn2.rowguid_reng_cob = cdr2.rowguid
                              WHERE LTRIM(RTRIM(cdr2.cob_num)) = LTRIM(RTRIM(@cob_num))
                          )
                    `)
                ]);

                if (!resEnc.recordset.length) return null;
                const encRow = resEnc.recordset[0];
                const encElig = evaluateClientRetentionEligibility(encRow);
                return {
                    ...encRow,
                    contribu_e: encElig.contribu_e,
                    porc_esp: encElig.porc_esp,
                    es_persona_natural: encElig.isPersonaNatural,
                    renglones: resReng.recordset,
                    formas_pago: resTP.recordset,
                    retenciones_iva: resIva.recordset,
                    retenciones_islr: resIslr.recordset,
                    sede_id: srv.id,
                    sede_nombre: srv.name
                };
            } catch (e) {
                return { sede_id: srv.id, sede_nombre: srv.name, error: e.message };
            }
        }));

        const found = results.filter(r => r && !r.error);
        if (!found.length)
            return res.status(404).json({ success: false, message: 'Cobro no encontrado.' });

        res.status(200).json({ success: true, count: found.length, data: results.filter(r => r !== null) });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error al consultar Cobro.', error: error.message });
    }
});

// --- ANULAR COBRO ---
router.post('/:cob_num/anular', async (req, res) => {
    try {
        const { cob_num } = req.params;
        const { sede } = req.query;

        const outcome = await executeWrite(sede || null, req.sqlAuth, async (pool) => {
            // Check if collection exists and is not already voided
            const resCob = await pool.request()
                .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                .query(`
                    SELECT anulado, RTRIM(co_cli) AS co_cli, RTRIM(co_sucu_in) AS co_sucu_in
                    FROM saCobro
                    WHERE LTRIM(RTRIM(cob_num)) = LTRIM(RTRIM(@cob_num))
                `);
            if (!resCob.recordset.length) throw new Error('Cobro no existe.');

            const cob = resCob.recordset[0];
            if (cob.anulado) {
                throw new Error(`El cobro ${cob_num} ya está anulado.`);
            }

            // Verificar si este cobro generó un anticipo (AJNM/ADEL) que ya fue aplicado o consumido en otro cobro activo
            const resAdvUsed = await pool.request()
                .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                .query(`
                    SELECT RTRIM(dv.co_tipo_doc) AS co_tipo_doc,
                           RTRIM(dv.nro_doc) AS nro_doc,
                           dv.saldo,
                           dv.total_neto
                    FROM saDocumentoVenta dv
                    WHERE LTRIM(RTRIM(ISNULL(dv.doc_orig, ''))) IN ('COBRO', 'COB')
                      AND LTRIM(RTRIM(ISNULL(dv.nro_orig, ''))) = LTRIM(RTRIM(@cob_num))
                      AND LTRIM(RTRIM(dv.co_tipo_doc)) IN ('AJNM', 'ADEL')
                      AND dv.anulado = 0
                `);
            for (const adv of resAdvUsed.recordset) {
                const resOther = await pool.request()
                    .input('co_tipo_doc', sql.Char(6), padProfit(adv.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(adv.nro_doc, 20))
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        SELECT TOP 1 RTRIM(r.cob_num) AS used_cob_num
                        FROM saCobroDocReng r
                        INNER JOIN saCobro c ON c.cob_num = r.cob_num
                        WHERE LTRIM(RTRIM(r.co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                          AND LTRIM(RTRIM(r.nro_doc)) = LTRIM(RTRIM(@nro_doc))
                          AND LTRIM(RTRIM(r.cob_num)) <> LTRIM(RTRIM(@cob_num))
                          AND c.anulado = 0
                          AND ABS(ISNULL(r.mont_cob, 0)) > 0.001
                    `);
                if (resOther.recordset.length > 0) {
                    throw new Error(`No se puede anular: el anticipo ${adv.co_tipo_doc} ${adv.nro_doc} generado por este cobro ya fue aplicado en el cobro ${resOther.recordset[0].used_cob_num}.`);
                }
                if (Number(adv.saldo || 0) < Number(adv.total_neto || 0) - 0.01) {
                    throw new Error(`No se puede anular: el anticipo ${adv.co_tipo_doc} ${adv.nro_doc} ya fue consumido total o parcialmente.`);
                }
            }

            // Fetch detail lines of paid documents
            const resReng = await pool.request()
                .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                .query(`
                    SELECT RTRIM(co_tipo_doc) AS co_tipo_doc, RTRIM(nro_doc) AS nro_doc, mont_cob, monto_retencion_iva, monto_retencion
                    FROM saCobroDocReng
                    WHERE LTRIM(RTRIM(cob_num)) = LTRIM(RTRIM(@cob_num))
                `);

            const transaction = new sql.Transaction(pool);
            await transaction.begin();

            try {
                const auditUser = (req.profitUser || 'API').substring(0, 10).toUpperCase();
                const sucuCode = cob.co_sucu_in || '01';

                // 1. Anular cabecera de Cobro
                await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .input('auditUser', sql.Char(6), padProfit(auditUser, 6))
                    .query(`
                        UPDATE saCobro
                        SET anulado = 1,
                            fe_us_mo = GETDATE(),
                            co_us_mo = @auditUser
                        WHERE LTRIM(RTRIM(cob_num)) = LTRIM(RTRIM(@cob_num))
                    `);

                // 2. Anular documentos de retención o diferenciales creados por este cobro (IVAN, ISLR, N/CR, N/DB, AJPA, AJNA)
                await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .input('auditUser', sql.Char(6), padProfit(auditUser, 6))
                    .query(`
                        UPDATE saDocumentoVenta
                        SET anulado = 1,
                            fe_us_mo = GETDATE(),
                            co_us_mo = @auditUser
                        WHERE DOC_ORIG = 'COBRO' AND LTRIM(RTRIM(NRO_ORIG)) = LTRIM(RTRIM(@cob_num))
                    `);

                // 3. Revertir saldo de los documentos cobrados (excluyendo retenciones y diferenciales auto-generados por este mismo cobro)
                for (const line of resReng.recordset) {
                    const lineTypeUpper = (line.co_tipo_doc || '').trim().toUpperCase();
                    if (['IVAN', 'IVAP', 'ISLR'].includes(lineTypeUpper)) continue;
                    const totalRebaje = Number(line.mont_cob || 0);
                    if (Math.abs(totalRebaje) > 0.001) {
                        await transaction.request()
                            .input('co_tipo_doc', sql.Char(6), padProfit(line.co_tipo_doc, 6))
                            .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                            .input('rebaje', sql.Decimal(18, 2), totalRebaje)
                            .input('auditUser', sql.Char(6), padProfit(auditUser, 6))
                            .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                            .query(`
                                UPDATE saDocumentoVenta
                                SET saldo = saldo + @rebaje,
                                    fe_us_mo = GETDATE(),
                                    co_us_mo = @auditUser
                                WHERE LTRIM(RTRIM(co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                                  AND LTRIM(RTRIM(nro_doc)) = LTRIM(RTRIM(@nro_doc))
                                  AND NOT (LTRIM(RTRIM(ISNULL(doc_orig, ''))) IN ('COBRO', 'COB') AND LTRIM(RTRIM(ISNULL(nro_orig, ''))) = LTRIM(RTRIM(@cob_num)))
                            `);

                        // Si es factura (FACT), revertir saldo también en saFacturaVenta
                        if (line.co_tipo_doc.trim().toUpperCase() === 'FACT') {
                            await transaction.request()
                                .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                                .input('rebaje', sql.Decimal(18, 2), totalRebaje)
                                .input('auditUser', sql.Char(6), padProfit(auditUser, 6))
                                .query(`
                                    UPDATE saFacturaVenta
                                    SET saldo = saldo + @rebaje,
                                        fe_us_mo = GETDATE(),
                                        co_us_mo = @auditUser
                                    WHERE LTRIM(RTRIM(doc_num)) = LTRIM(RTRIM(@nro_doc))
                                `);
                        }
                    }
                }


                // 4. Anular movimientos de caja asociados
                await transaction.request()
                    .input('sNro_Cobro', sql.Char(20), padProfit(cob_num, 20))
                    .input('sCo_Us_Mo', sql.Char(6), padProfit(auditUser, 6))
                    .input('sCo_Sucu_Mo', sql.Char(6), padProfit(sucuCode, 6))
                    .input('sRevisado', sql.Char(1), null)
                    .input('sTrasnfe', sql.Char(1), null)
                    .execute('pv_ActualizarMovCajaAsocCobroAnular');

                // 5. Anular movimientos de banco asociados y recalcular saSaldoBanco
                const resAffectedBankCtas = await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        SELECT DISTINCT RTRIM(cod_cta) AS cod_cta
                        FROM saMovimientoBanco
                        WHERE LTRIM(RTRIM(cob_pag)) = LTRIM(RTRIM(@cob_num))
                          AND origen = 'COB'
                          AND anulado = 0
                          AND NULLIF(LTRIM(RTRIM(cod_cta)), '') IS NOT NULL
                    `);

                await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .input('auditUser', sql.Char(6), padProfit(auditUser, 6))
                    .query(`
                        UPDATE saMovimientoBanco
                        SET anulado = 1,
                            fe_us_mo = GETDATE(),
                            co_us_mo = @auditUser
                        WHERE LTRIM(RTRIM(cob_pag)) = LTRIM(RTRIM(@cob_num)) AND origen = 'COB'
                    `);

                for (const row of resAffectedBankCtas.recordset) {
                    await syncSaldoBanco(transaction, row.cod_cta);
                }

                await transaction.commit();
                return { success: true, cob_num: cob_num };
            } catch (err) {
                if (transaction._aborted === false) await transaction.rollback();
                throw err;
            }
        });

        return writeResponse(res, outcome);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error al anular cobro.', error: error.message });
    }
});

// --- GUARDAR COBRO ---
router.post('/', async (req, res) => {
    const data = req.body;
    const isDirectAdvance = Boolean(data.is_advance);
    const renglonesInput = Array.isArray(data.renglones) ? data.renglones : [];
    console.log("📥 [AGENT] Recibiendo Cobro (SAVE):", JSON.stringify({ ...data, is_advance: isDirectAdvance, renglones: renglonesInput.length, formas_pago: data.formas_pago?.length }, null, 2));

    if (!data.co_cli || !data.formas_pago || (!isDirectAdvance && !Array.isArray(data.renglones))) {
        return res.status(400).json({ success: false, message: 'Campos obligatorios: co_cli, renglones, formas_pago' });
    }

    if (isDirectAdvance) {
        const totalCheckBs = (Array.isArray(data.formas_pago) ? data.formas_pago : []).reduce(
            (acc, fp) => acc + Math.abs(Number(fp.mont_doc || fp.monto || 0)),
            0
        );
        if (!(totalCheckBs > 0.01)) {
            return res.status(400).json({ success: false, message: 'Para registrar un anticipo debe indicar al menos una forma de pago con monto mayor a 0.' });
        }
    }

    const outcome = await executeWrite(req.query.sede || null, req.sqlAuth, async (pool, srv) => {
        const configuredCtaIE = (data.co_cta_ingr_egr || srv.sql_config?.profit_defaults?.default_cta_ingr_egr || srv.profit_defaults?.default_cta_ingr_egr || '').trim();

        // Cargar Catálogos para valores predeterminados
        const [resVen, resSucu, resCtaIE] = await Promise.all([
            pool.request().query(`SELECT TOP 1 RTRIM(co_ven) AS co_ven FROM saVendedor`),
            pool.request().query(`SELECT TOP 1 RTRIM(co_sucur) AS co_sucur FROM saSucursal`),
            pool.request().query(`
                SELECT TOP 1 RTRIM(co_cta_ingr_egr) AS co_cta_ingr_egr 
                FROM saCuentaIngEgr 
                ORDER BY 
                    CASE 
                        WHEN RTRIM(co_cta_ingr_egr) = '${configuredCtaIE.replace(/'/g, "''")}' THEN 0 
                        WHEN RTRIM(co_cta_ingr_egr) = 'I-001' THEN 1 
                        WHEN RTRIM(co_cta_ingr_egr) = '01' THEN 2 
                        ELSE 3 
                    END
            `)
        ]);

        const defVen = resVen.recordset[0]?.co_ven || '01';
        const defSucu = resSucu.recordset[0]?.co_sucur || '01';
        const defCtaIE = resCtaIE.recordset[0]?.co_cta_ingr_egr || configuredCtaIE || 'I-001';

        const auditUser = (req.profitUser || req.sqlAuth?.user || 'API').substring(0, 10).toUpperCase();
        const cobroFechaStr = (data.fecha && String(data.fecha).match(/^\d{4}-\d{2}-\d{2}$/)) 
            ? String(data.fecha).trim() 
            : new Date().toISOString().split('T')[0];
        const tsDate = new Date(`${cobroFechaStr}T12:00:00`);
        const generarDiferencial = data.generar_diferencial !== false && data.aplicar_diferencial !== false;

        const branchCodes = srv.profit_branch_codes || [];
        const defaultCodeObj = branchCodes.find(b => b.is_default === true) || branchCodes[0] || { code: defSucu };
        const sucuCode = defaultCodeObj.code;

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            // 1. Obtener correlativo de Cobro (COBRO / V024)
            const corrRes = await getProximoConsecutivo({
                runner: transaction,
                co_tipo_serie: 'COBRO',
                co_sucur: sucuCode
            });
            const cobNum = corrRes.docNum;
            console.log(`✨ [AGENT] Nuevo número de cobro generado: ${cobNum} (Prefijo: '${corrRes.prefijo}', ProxN: ${corrRes.proxN})`);

            // 2. Determinar el vendedor efectivo de la factura cobrada
            let effectiveCoVen = (data.co_ven && data.co_ven.trim() !== '' && data.co_ven.trim() !== '01') ? data.co_ven.trim() : null;
            if (!effectiveCoVen && renglonesInput.length > 0) {
                const targetLine = renglonesInput.find(r => r.co_tipo_doc?.trim()?.toUpperCase() === 'FACT' || r.nro_doc);
                if (targetLine && targetLine.nro_doc) {
                    try {
                        const rVen = await transaction.request()
                            .input('nro_doc', sql.Char(20), padProfit(targetLine.nro_doc.trim(), 20))
                            .query(`
                                SELECT TOP 1 RTRIM(ISNULL(f.co_ven, dv.co_ven)) AS co_ven
                                FROM saDocumentoVenta dv
                                LEFT JOIN saFacturaVenta f ON RTRIM(dv.nro_doc) = RTRIM(f.doc_num) AND RTRIM(dv.co_tipo_doc) = 'FACT'
                                WHERE RTRIM(dv.nro_doc) = RTRIM(@nro_doc)
                            `);
                        if (rVen.recordset[0]?.co_ven) {
                            effectiveCoVen = rVen.recordset[0].co_ven.trim();
                        }
                    } catch (eVen) {
                        console.warn('[COBROS] No se pudo obtener vendedor de la factura:', eVen.message);
                    }
                }
            }
            if (!effectiveCoVen) {
                effectiveCoVen = data.co_ven || defVen;
            }

            // 2.1 Insertar Cabecera de Cobro
            const rH = new sql.Request(transaction);
            rH.input('sCob_Num', sql.Char(20), padProfit(cobNum, 20));
            rH.input('sRecibo', sql.Char(15), null);
            rH.input('sCo_cli', sql.Char(16), padProfit(data.co_cli, 16));
            rH.input('sCo_ven', sql.Char(6), padProfit(effectiveCoVen, 6));
            let collectionMone = data.co_mone || 'USD';
            if (collectionMone.trim().toUpperCase() === 'US$') {
                collectionMone = 'USD';
            }
            rH.input('sCo_Mone', sql.Char(6), padProfit(collectionMone, 6));
            rH.input('deTasa', sql.Decimal(21, 8), Number(data.tasa || 1));
            rH.input('sdFecha', sql.SmallDateTime, tsDate);
            rH.input('bAnulado', sql.Bit, 0);

            let totalAbonoBs = 0;
            renglonesInput.forEach((line) => {
                totalAbonoBs += Number(line.mont_cob || 0);
            });

            let totalFormasPagoBs = 0;
            if (data.formas_pago && Array.isArray(data.formas_pago)) {
                data.formas_pago.forEach((fp) => {
                    totalFormasPagoBs += Math.abs(Number(fp.mont_doc || fp.monto || 0));
                });
            }

            let finalMontoHeader = 0;
            if (data.formas_pago && data.formas_pago.length > 0) {
                finalMontoHeader = collectionMone === 'USD' 
                    ? Math.round((totalFormasPagoBs / Number(data.tasa || 1)) * 100) / 100 
                    : totalFormasPagoBs;
            } else {
                finalMontoHeader = 0.00;
            }
            rH.input('deMonto', sql.Decimal(18, 2), finalMontoHeader);
            rH.input('sDis_cen', sql.VarChar(sql.MAX), null);
            const defaultDescrip = isDirectAdvance ? `ANTICIPO CLIENTE ${data.co_cli}` : 'COBRO DE CLIENTE';
            rH.input('sDescrip', sql.VarChar(60), ((data.descrip && String(data.descrip).trim()) ? String(data.descrip).trim() : defaultDescrip).substring(0, 60));
            rH.input('sCo_Us_In', sql.Char(6), padProfit(auditUser, 6));
            rH.input('sCo_Sucu_In', sql.Char(6), padProfit(sucuCode, 6));
            rH.input('sRevisado', sql.Char(1), null);
            rH.input('sTrasnfe', sql.Char(1), null);

            await rH.execute('pInsertarCobro');

            // Mapas para relacionar los renglones (Padre-Hijo)
            const rengDocGuidMap = new Map(); // nro_doc -> rowguid de saCobroDocReng
            const insertedRenglones = []; // Arreglo para ordenar y guardar guids finales

            // 3. Insertar Renglones de Documentos (saCobroDocReng)
            // Primero insertamos los registros de débito (FACT, NDEB, etc.) para generar los rowguid Padres
            const parentTypes = ['FACT', 'NDEB', 'N/DB', 'GIRO', 'AJPA', 'AJPM'];
            const creditDocTypes = ['N/CR', 'AJNA', 'AJNM', 'ADEL'];
            const parentLines = renglonesInput.filter(r => parentTypes.includes((r.co_tipo_doc || '').trim().toUpperCase()));
            const childLines = renglonesInput.filter(r => !parentTypes.includes((r.co_tipo_doc || '').trim().toUpperCase()));

            // 2.3 Procesar Retención de Timbre Fiscal 1x1000 (AJNM) para Entes Gubernamentales
            if (!isDirectAdvance && data.timbre_fiscal && (data.timbre_fiscal.aplicar || Number(data.timbre_fiscal.monto_bs) > 0.01)) {
                const timbreMontoBs = Math.round((Number(data.timbre_fiscal.monto_bs) || 0) * 100) / 100;
                if (timbreMontoBs > 0.01) {
                    const corrAj = await getProximoConsecutivo({
                        runner: transaction,
                        co_tipo_serie: 'V012',
                        co_consecutivos: ['DOC_VEN_AJNM'],
                        co_sucur: sucuCode,
                        table: 'saDocumentoVenta',
                        col: 'nro_doc'
                    });
                    const ajDocNum = corrAj.docNum;
                    const timbreTag = resolveTimbreTag(data.timbre_fiscal);
                    const ajObserva = `RETENCION TIMBRE FISCAL ${timbreTag} COBRO N° ${cobNum}`.substring(0, 120);

                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit('AJNM', 6))
                        .input('nro_doc', sql.Char(20), padProfit(ajDocNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                        .input('co_ven', sql.Char(6), padProfit(effectiveCoVen || '01', 6))
                        .input('co_mone', sql.Char(6), padProfit(data.co_mone || 'USD', 6))
                        .input('tasa', sql.Decimal(21, 8), data.tasa || 1.00)
                        .input('observa', sql.VarChar(120), ajObserva)
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 0)
                        .input('nro_orig', sql.VarChar(20), cobNum)
                        .input('total_bruto', sql.Decimal(18, 2), timbreMontoBs)
                        .input('total_neto', sql.Decimal(18, 2), timbreMontoBs)
                        .input('saldo', sql.Decimal(18, 2), timbreMontoBs)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, @nro_doc, @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0.00, 0.00
                            )
                        `);

                    childLines.push({
                        co_tipo_doc: 'AJNM',
                        nro_doc: ajDocNum,
                        mont_cob: timbreMontoBs,
                        monto_retencion_iva: 0,
                        monto_retencion: 0,
                        parent_doc: parentLines[0]?.nro_doc
                    });

                    console.log(`✨ [COBROS] Retención Timbre Fiscal ${timbreTag} generada como AJNM ${ajDocNum} (${timbreMontoBs} Bs) para cobro ${cobNum}`);
                }
            }

            const sortedRenglones = [...parentLines, ...childLines];

            // Calcular monto total de créditos aplicados presentes en los renglones child
            const totalCreditInCobro = childLines.reduce((acc, c) => {
                const cType = c.co_tipo_doc?.trim()?.toUpperCase();
                return creditDocTypes.includes(cType) ? acc + Math.abs(Number(c.mont_cob) || 0) : acc;
            }, 0);

            const cliEligRes = await transaction.request()
                .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                .query(`
                    SELECT TOP 1 RTRIM(co_cli) AS co_cli, RTRIM(ISNULL(rif, '')) AS rif,
                           RTRIM(ISNULL(tipo_per, '')) AS tipo_per, contrib, contribu_e, ISNULL(porc_esp, 0) AS porc_esp
                    FROM saCliente
                    WHERE LTRIM(RTRIM(co_cli)) = LTRIM(RTRIM(@co_cli))
                `);
            const clientRetentionElig = evaluateClientRetentionEligibility(
                cliEligRes.recordset[0] || { co_cli: data.co_cli }
            );

            let nextRengNum = 1;
            for (let i = 0; i < sortedRenglones.length; i++) {
                const line = sortedRenglones[i];
                const rengNum = nextRengNum++;
                const docGuid = sql.UniqueIdentifier;

                // Determinar rowguid_reng_ori para notas de crédito/retenciones asociadas
                let parentGuid = null;
                if (!parentTypes.includes(line.co_tipo_doc.trim().toUpperCase())) {
                    const lookupKey = line.parent_doc ? line.parent_doc.trim() : line.nro_doc?.trim();
                    parentGuid = rengDocGuidMap.get(lookupKey);
                    // Seguridad: si no se encontró por lookupKey pero existen documentos de débito padres registrados en este cobro,
                    // enlazar automáticamente al primer documento padre registrado
                    if (!parentGuid && parentLines.length > 0) {
                        const firstParentKey = parentLines[0].nro_doc ? parentLines[0].nro_doc.trim() : null;
                        if (firstParentKey && rengDocGuidMap.has(firstParentKey)) {
                            parentGuid = rengDocGuidMap.get(firstParentKey);
                        }
                    }
                }

                // 3.0. Consultar saDocumentoVenta para obtener tasa, saldo y moneda original de la factura
                let docSaldo = 0;
                let docTasa = 1;
                let docMone = 'BS';
                let docCoCli = data.co_cli;
                let docCoVen = data.co_ven || defVen;

                let docFecEmisStr = '';
                let docNControl = '';
                let docOrig = '';
                let docNroOrig = '';
                let docTotalNeto = 0;
                let docMontoImp = 0;
                let docCoSucuIn = '';
                let docImpfisfac = '';
                const docTypeUpper = line.co_tipo_doc.trim().toUpperCase();
                const isNcLine = ['N/CR', 'NCR'].includes(docTypeUpper);
                const queryTypes = ['FACT', 'NDEB', 'N/DB', 'GIRO', 'AJPA', 'AJPM', 'N/CR', 'NCR', 'AJNA', 'AJNM', 'ADEL'];
                if (queryTypes.includes(docTypeUpper)) {
                    const docInfo = await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit(line.co_tipo_doc, 6))
                        .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                        .query(`
                            SELECT RTRIM(dv.co_mone) AS co_mone, dv.tasa, dv.saldo, dv.total_neto, dv.co_cli, dv.co_ven,
                                   ISNULL(dv.monto_imp, 0) AS monto_imp,
                                   RTRIM(ISNULL(dv.co_sucu_in, '')) AS co_sucu_in,
                                   COALESCE(NULLIF(RTRIM(fv.impfisfac), ''), NULLIF(RTRIM(fv.impfis), ''), NULLIF(RTRIM(dv.impfisfac), ''), RTRIM(ISNULL(dv.impfis, ''))) AS impfisfac,
                                   RTRIM(ISNULL(dv.n_control, '')) AS n_control,
                                   RTRIM(ISNULL(dv.doc_orig, '')) AS doc_orig,
                                   RTRIM(ISNULL(dv.nro_orig, '')) AS nro_orig,
                                   CONVERT(VARCHAR(10), dv.fec_emis, 120) AS fec_emis_str
                            FROM saDocumentoVenta dv WITH (UPDLOCK, ROWLOCK)
                            LEFT JOIN saFacturaVenta fv
                                ON LTRIM(RTRIM(dv.co_tipo_doc)) = 'FACT'
                               AND fv.doc_num = dv.nro_doc
                            WHERE LTRIM(RTRIM(dv.co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                              AND LTRIM(RTRIM(dv.nro_doc)) = LTRIM(RTRIM(@nro_doc))
                        `);
                    if (docInfo.recordset.length > 0) {
                        docSaldo = Number(docInfo.recordset[0].saldo || 0);
                        docTotalNeto = Number(docInfo.recordset[0].total_neto || docSaldo);
                        docMontoImp = Number(docInfo.recordset[0].monto_imp || 0);
                        docCoSucuIn = docInfo.recordset[0].co_sucu_in || '';
                        docImpfisfac = docInfo.recordset[0].impfisfac || '';
                        docTasa = Number(docInfo.recordset[0].tasa || 1);
                        docMone = docInfo.recordset[0].co_mone || 'BS';
                        docCoCli = docInfo.recordset[0].co_cli || docCoCli;
                        docCoVen = docInfo.recordset[0].co_ven || docCoVen;
                        docNControl = docInfo.recordset[0].n_control || '';
                        docOrig = docInfo.recordset[0].doc_orig || '';
                        docNroOrig = docInfo.recordset[0].nro_orig || '';
                        docFecEmisStr = docInfo.recordset[0].fec_emis_str || '';
                    }
                }

                let finalMontCob = Math.abs(Number(line.mont_cob || 0));
                let adjustedMontoRetencionIva = Math.abs(Number(line.monto_retencion_iva || 0));
                let adjustedMontoRetencion = Math.abs(Number(line.monto_retencion || 0));
                const hasLineRetention = adjustedMontoRetencionIva > 0.005 || adjustedMontoRetencion > 0.005;

                // Validación estricta de elegibilidad fiscal del cliente y del documento antes de aplicar retenciones
                if (adjustedMontoRetencionIva > 0.005) {
                    if (clientRetentionElig.isPersonaNatural) {
                        throw new Error('El cliente es Persona Natural; no aplican retenciones de IVA.');
                    }
                    if (!clientRetentionElig.canRetainIva) {
                        throw new Error('El cliente no es Contribuyente Especial con porcentaje de retención activo; no aplica retención de IVA.');
                    }
                    if (!['FACT', 'N/DB', 'NDEB', 'N/CR', 'NCR'].includes(docTypeUpper)) {
                        throw new Error(`El tipo de documento ${docTypeUpper} no admite retención de IVA.`);
                    }
                    if (!isNcLine) {
                        const isDebitFiscal = isFiscalDebitDocRow({
                            coSucuIn: docCoSucuIn,
                            montoImp: docMontoImp,
                            impfisfac: docImpfisfac,
                            defaultFiscalSucu: sucuCode
                        });
                        if (!isDebitFiscal) {
                            throw new Error(`No se puede registrar retención de IVA en el documento ${line.nro_doc.trim()} porque no es un documento fiscal.`);
                        }
                    }
                    if (!(docMontoImp > 0)) {
                        throw new Error(`No se puede registrar retención de IVA en el documento ${line.nro_doc.trim()} porque no posee IVA gravado.`);
                    }
                }

                if (adjustedMontoRetencion > 0.005) {
                    if (clientRetentionElig.isPersonaNatural) {
                        throw new Error('El cliente es Persona Natural; no aplica retención de ISLR.');
                    }
                    if (!['FACT', 'N/DB', 'NDEB'].includes(docTypeUpper)) {
                        throw new Error(`El tipo de documento ${docTypeUpper} no admite retención de ISLR.`);
                    }
                    const isDebitFiscal = isFiscalDebitDocRow({
                        coSucuIn: docCoSucuIn,
                        montoImp: docMontoImp,
                        impfisfac: docImpfisfac,
                        defaultFiscalSucu: sucuCode
                    });
                    if (!isDebitFiscal) {
                        throw new Error(`No se puede registrar retención de ISLR en el documento ${line.nro_doc.trim()} porque no es un documento fiscal.`);
                    }
                }

                // Respaldo de seguridad: si es un documento de crédito (N/CR, AJNA, AJNM, ADEL) y vino con mont_cob = 0 pero tiene saldo
                if (creditDocTypes.includes(docTypeUpper) && finalMontCob <= 0.005) {
                    if (hasLineRetention) {
                        // Registro exclusivo de retención sobre N/CR conservando intacto el crédito remanente
                        finalMontCob = 0;
                    } else if (docSaldo > 0 && childLines.length === 1 && parentLines.length === 0) {
                        finalMontCob = docSaldo;
                    } else {
                        // Si no se asignó monto ni retención en este cobro, omitir para no amortizar indebidamente
                        continue;
                    }
                }

                let diffBs = 0;

                let totalRebaje = finalMontCob + adjustedMontoRetencionIva + adjustedMontoRetencion;
                const isExclusiveNcRetention = isNcLine && hasLineRetention && finalMontCob <= 0.005;
                if (queryTypes.includes(docTypeUpper) && !isExclusiveNcRetention && docSaldo <= 0.01 && totalRebaje > 0.01) {
                    throw new Error(`El documento ${docTypeUpper} ${line.nro_doc.trim()} ya fue cobrado en su totalidad (saldo Bs. 0,00). Recargue la pantalla para actualizar los documentos pendientes.`);
                }

                const isFactura = docTypeUpper === 'FACT';
                const isPreviousDateDoc = docFecEmisStr && docFecEmisStr < cobroFechaStr;
                const rateCobro = Number(data.tasa || 1);

                // Diferencial Cambiario SOLO para facturas de venta (FACT) cuando esté habilitado
                if (generarDiferencial && isFactura && isPreviousDateDoc && docSaldo > 0 && docTasa > 0 && rateCobro > docTasa) {
                    // Llevar saldo en Bs a USD según la tasa del documento
                    const saldoUsd = docSaldo / docTasa;
                    // Calcular equivalente en Bs a la tasa actual
                    const montoBsActual = Math.round((saldoUsd * rateCobro) * 100) / 100;
                    // El diferencial en Bs que se registrará en N/DB
                    diffBs = Math.max(0, Math.round((montoBsActual - docSaldo) * 100) / 100);

                    // La factura original se amortiza exactamente por su saldo en Bs original (dejándola en Bs 0,00)
                    finalMontCob = Math.max(0, docSaldo - adjustedMontoRetencionIva - adjustedMontoRetencion);
                    totalRebaje = finalMontCob + adjustedMontoRetencionIva + adjustedMontoRetencion;
                } else {
                    // Control de Saldo Máximo (Capping): El rebaje total no puede exceder el saldo actual del documento
                    if (totalRebaje > docSaldo) {
                        const excess = totalRebaje - docSaldo;
                        const maxOverpayTolerance = Math.max(25.0, (rateCobro > 0 ? rateCobro : docTasa) * 0.05);
                        if (excess > maxOverpayTolerance) {
                            throw new Error(`El monto aplicado a ${docTypeUpper} ${line.nro_doc.trim()} excede su saldo pendiente actual (saldo Bs. ${docSaldo.toFixed(2)}). Recargue la pantalla para actualizar los documentos pendientes.`);
                        }
                        finalMontCob = Math.max(0, finalMontCob - excess);
                        totalRebaje = finalMontCob + adjustedMontoRetencionIva + adjustedMontoRetencion;
                    } else if (!creditDocTypes.includes(docTypeUpper) && docSaldo > 0 && (docSaldo - totalRebaje) > 0) {
                        // Tolerancia contable de redondeo al saldar documentos de débito en divisa o bolívares:
                        // Si la diferencia restante es menor o igual a 0.02 USD (o menor o igual a 25 Bs o a 0.02 * tasa),
                        // o si la diferencia coincide con los créditos amortizados en este cobro,
                        // amortizar automáticamente el 100% del saldo en Bs del documento para saldar a Bs 0,00 exactos
                        const diffPendingBs = docSaldo - totalRebaje;
                        const diffPendingUsd = rateCobro > 0 ? (diffPendingBs / rateCobro) : 0;
                        const maxBsTolerance = Math.max(25.0, (rateCobro > 0 ? rateCobro : docTasa) * 0.02);
                        if (
                            diffPendingUsd <= 0.02 ||
                            diffPendingBs <= maxBsTolerance ||
                            (parentLines.length === 1 && totalCreditInCobro > 0 && Math.abs(diffPendingBs - totalCreditInCobro) <= maxBsTolerance)
                        ) {
                            finalMontCob = Math.max(0, docSaldo - adjustedMontoRetencionIva - adjustedMontoRetencion);
                            totalRebaje = docSaldo;
                        }
                    } else if (creditDocTypes.includes(docTypeUpper) && finalMontCob > 0.005 && docSaldo > 0 && (docSaldo - totalRebaje) > 0 && (docSaldo - totalRebaje) <= 0.05) {
                        // En documentos de crédito aplicados contra facturas, solo absorber diferencias residuales de centavos (<= 0.05 Bs)
                        finalMontCob = Math.max(0, docSaldo - adjustedMontoRetencionIva - adjustedMontoRetencion);
                        totalRebaje = docSaldo;
                    }
                }

                try {
                    require('fs').appendFileSync('scratch_cobro_log.txt', `\n[${new Date().toISOString()}] nro_doc=${line.nro_doc}, docMone=${docMone}, docTasa=${docTasa}, docSaldo=${docSaldo}, origMontCob=${line.mont_cob}, finalMontCob=${finalMontCob}, diffBs=${diffBs}, data.tasa=${data.tasa}`);
                } catch (e) { }

                const rR = new sql.Request(transaction);

                const guidResult = await transaction.request().query('SELECT NEWID() AS guid');
                const lineGuid = guidResult.recordset[0].guid;
                rengDocGuidMap.set(line.nro_doc?.trim(), lineGuid);
                const lineTipoOrigen = (generarDiferencial && isFactura && Math.abs(diffBs) > 0.01) ? 2 : null;

                await transaction.request()
                    .input('reng_num', sql.Int, rengNum)
                    .input('cob_num', sql.Char(20), padProfit(cobNum, 20))
                    .input('co_tipo_doc', sql.Char(6), padProfit(line.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                    .input('mont_cob', sql.Decimal(18, 2), totalRebaje)
                    .input('monto_retencion_iva', sql.Decimal(18, 5), adjustedMontoRetencionIva)
                    .input('monto_retencion', sql.Decimal(18, 2), adjustedMontoRetencion)
                    .input('rowguid_reng_ori', sql.UniqueIdentifier, parentGuid)
                    .input('tipo_origen', sql.Int, lineTipoOrigen)
                    .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                    .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                    .input('rowguid', sql.UniqueIdentifier, lineGuid)
                    .query(`
                        INSERT INTO saCobroDocReng (
                            reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                            dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                            reten_tercero_rowguid_ori, tipo_doc, num_doc, rowguid_reng_ori,
                            tipo_origen, gen_origen, co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo,
                            trasnfe, revisado, rowguid
                        ) VALUES (
                            @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                            0.00, 0.00, @monto_retencion_iva, @monto_retencion,
                            NULL, NULL, NULL, @rowguid_reng_ori,
                            @tipo_origen, NULL, @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(),
                            NULL, NULL, @rowguid
                        )
                    `);

                // 3.1 Rebajar el saldo del documento en saDocumentoVenta usando el monto original ajustado
                totalRebaje = finalMontCob + adjustedMontoRetencionIva + adjustedMontoRetencion;
                const saldoZeroThreshold = creditDocTypes.includes(docTypeUpper) ? 0.05 : 2.00;
                await transaction.request()
                    .input('co_tipo_doc', sql.Char(6), padProfit(line.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                    .input('rebaje', sql.Decimal(18, 2), totalRebaje)
                    .input('zero_thresh', sql.Decimal(18, 2), saldoZeroThreshold)
                    .input('user', sql.Char(6), padProfit(auditUser, 6))
                    .query(`
                        UPDATE saDocumentoVenta
                        SET saldo = CASE WHEN (saldo - @rebaje) <= @zero_thresh OR (@zero_thresh >= 2.00 AND (saldo - @rebaje) <= (@rebaje * 0.001)) THEN 0.00 ELSE saldo - @rebaje END,
                            fe_us_mo = GETDATE(),
                            co_us_mo = @user
                        WHERE LTRIM(RTRIM(co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                          AND LTRIM(RTRIM(nro_doc)) = LTRIM(RTRIM(@nro_doc))
                    `);

                // Si el tipo de documento es FACT (Factura), también debemos rebajar el saldo en saFacturaVenta
                if (line.co_tipo_doc.trim().toUpperCase() === 'FACT') {
                    await transaction.request()
                        .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                        .input('rebaje', sql.Decimal(18, 2), totalRebaje)
                        .input('user', sql.Char(6), padProfit(auditUser, 6))
                        .query(`
                            UPDATE saFacturaVenta
                            SET saldo = CASE WHEN (saldo - @rebaje) <= 2.00 OR (saldo - @rebaje) <= (@rebaje * 0.001) THEN 0.00 ELSE saldo - @rebaje END,
                                fe_us_mo = GETDATE(),
                                co_us_mo = @user
                            WHERE LTRIM(RTRIM(doc_num)) = LTRIM(RTRIM(@nro_doc))
                        `);
                }


                // 3.2 Generar documentos de retención de IVA (IVAN en débito / IVAP en N/CR con origen fiscal) e ISLR en saDocumentoVenta
                if (adjustedMontoRetencionIva > 0) {
                    const retIvaMatch = data.retenciones_iva?.find(r => r.nro_doc_asoc?.trim() === line.nro_doc?.trim());
                    const numComprobante = (retIvaMatch?.num_comprobante || '').trim();

                    if (!numComprobante) {
                        throw new Error(`Debe especificar el número de comprobante de retención de IVA para el documento ${line.nro_doc.trim()}.`);
                    }

                    let ncrOriginDocNum = '';
                    if (isNcLine) {
                        const origCheck = await resolveNcrOriginDoc(transaction, {
                            nroDoc: line.nro_doc,
                            docOrig,
                            nroOrig: docNroOrig,
                            defaultFiscalSucu: sucuCode
                        });

                        const providedAffected = (retIvaMatch?.numero_documento_afectado || '').trim();
                        const validProvidedAffected = (providedAffected && providedAffected !== '0' && providedAffected !== line.nro_doc.trim())
                            ? providedAffected
                            : '';

                        ncrOriginDocNum = origCheck.numDocOrig || validProvidedAffected;

                        if (!ncrOriginDocNum) {
                            throw new Error(`No se puede guardar retención de IVA en la Nota de Crédito ${line.nro_doc.trim()} porque no posee un documento de origen fiscal asociado.`);
                        }
                        if (origCheck.row && !origCheck.isFiscal) {
                            throw new Error(`No se puede guardar retención de IVA en la Nota de Crédito ${line.nro_doc.trim()} porque su documento de origen (${ncrOriginDocNum}) no es fiscal.`);
                        }
                    }

                    const { retDocType, retDocNum: ivanNum } = await resolveIvaRetentionDocInfo(transaction, {
                        isNcLine,
                        sucuCode
                    });

                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit(retDocType, 6))
                        .input('nro_doc', sql.Char(20), padProfit(ivanNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                        .input('co_ven', sql.Char(6), padProfit(data.co_ven || defVen, 6))
                        .input('co_mone', sql.Char(6), padProfit(docMone, 6))
                        .input('tasa', sql.Decimal(21, 8), docTasa)
                        .input('observa', sql.VarChar(120), `COBRO N° ${cobNum}`)
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 0)
                        .input('nro_orig', sql.VarChar(20), cobNum)
                        .input('total_bruto', sql.Decimal(18, 2), adjustedMontoRetencionIva)
                        .input('total_neto', sql.Decimal(18, 2), adjustedMontoRetencionIva)
                        .input('saldo', sql.Decimal(18, 2), 0.00)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('num_comprobante', sql.Char(14), numComprobante.substring(0, 14))
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca, num_comprobante, tipo_imp
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, '', @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0, 0, @num_comprobante, 7
                            )
                        `);

                    // Insertar renglón de IVAN / IVAP en saCobroDocReng enlazado al documento afectado mediante rowguid_reng_ori
                    const ivanRengNum = nextRengNum++;
                    const ivanRengGuidResult = await transaction.request().query('SELECT NEWID() AS guid');
                    const ivanRengGuid = ivanRengGuidResult.recordset[0].guid;

                    await transaction.request()
                        .input('reng_num', sql.Int, ivanRengNum)
                        .input('cob_num', sql.Char(20), padProfit(cobNum, 20))
                        .input('co_tipo_doc', sql.Char(6), padProfit(retDocType, 6))
                        .input('nro_doc', sql.Char(20), padProfit(ivanNum, 20))
                        .input('mont_cob', sql.Decimal(18, 2), adjustedMontoRetencionIva)
                        .input('rowguid_reng_ori', sql.UniqueIdentifier, lineGuid)
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('rowguid', sql.UniqueIdentifier, ivanRengGuid)
                        .query(`
                            INSERT INTO saCobroDocReng (
                                reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                                dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                                rowguid_reng_ori, co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                                0.00, 0.00, 0.00, 0.00,
                                @rowguid_reng_ori, @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(), @rowguid
                            )
                        `);

                    // Insertar registro detallado en saCobroRetenIvaReng apuntando a ivanRengGuid (estándar nativo Profit Plus 2K12)
                    const today = new Date();
                    const defaultPeriod = Number(today.getFullYear() + String(today.getMonth() + 1).padStart(2, '0'));
                    const periodNum = retIvaMatch?.periodo_impositivo ? Number(retIvaMatch.periodo_impositivo) : defaultPeriod;
                    let clientRif = retIvaMatch?.rif_contribuyente || '';
                    if (!clientRif) {
                        const cliR = await transaction.request()
                            .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                            .query('SELECT TOP 1 RTRIM(rif) AS rif FROM saCliente WHERE RTRIM(co_cli) = RTRIM(@co_cli)');
                        clientRif = cliR.recordset[0]?.rif || '';
                    }
                    const cleanRif = clientRif.replace(/[^A-Za-z0-9]/g, '').substring(0, 10);
                    const companyRif = (srv.rif || retIvaMatch?.rif_comprador || 'J000000000').replace(/[^A-Za-z0-9]/g, '').substring(0, 10);
                    const alicuota = Number(retIvaMatch?.alicuota || 16);
                    const baseImp = Number(retIvaMatch?.base_imponible || (adjustedMontoRetencionIva / (alicuota / 100 * 0.75)));
                    const docDate = retIvaMatch?.fecha_documento ? new Date(retIvaMatch.fecha_documento) : (docFecEmisStr ? new Date(docFecEmisStr) : tsDate);
                    const tipoDocSeniat = isNcLine ? 'N/CR' : (docTypeUpper === 'NDEB' ? 'N/DB' : line.co_tipo_doc.trim().substring(0, 4));
                    const docAfectadoSeniat = isNcLine
                        ? ncrOriginDocNum
                        : ((retIvaMatch?.numero_documento_afectado && retIvaMatch.numero_documento_afectado.trim() !== line.nro_doc.trim())
                            ? retIvaMatch.numero_documento_afectado.trim()
                            : '0');

                    await transaction.request()
                        .input('reng_num', sql.Int, 1)
                        .input('rowguid_reng_cob', sql.UniqueIdentifier, ivanRengGuid)
                        .input('rif_contribuyente', sql.Char(10), padProfit(cleanRif, 10))
                        .input('periodo_impositivo', sql.Decimal(6, 0), periodNum)
                        .input('fecha_documento', sql.SmallDateTime, docDate)
                        .input('tipo_operacion', sql.Char(1), 'C')
                        .input('tipo_documento', sql.Char(4), padProfit(tipoDocSeniat, 4))
                        .input('rif_comprador', sql.Char(10), padProfit(companyRif, 10))
                        .input('numero_documento', sql.Char(20), padProfit(retIvaMatch?.numero_documento || line.nro_doc, 20))
                        .input('numero_control_documento', sql.Char(20), padProfit(retIvaMatch?.numero_control_documento || docNControl || line.nro_doc, 20))
                        .input('monto_documento', sql.Decimal(15, 2), Number(retIvaMatch?.monto_documento || docTotalNeto || docSaldo || adjustedMontoRetencionIva))
                        .input('base_imponible', sql.Decimal(15, 2), baseImp)
                        .input('monto_ret_imp', sql.Decimal(15, 2), adjustedMontoRetencionIva)
                        .input('numero_documento_afectado', sql.Char(20), padProfit(docAfectadoSeniat, 20))
                        .input('num_comprobante', sql.Char(14), padProfit(numComprobante.substring(0, 14), 14))
                        .input('monto_excento', sql.Decimal(15, 2), Number(retIvaMatch?.monto_excento || 0))
                        .input('alicuota', sql.Decimal(5, 2), alicuota)
                        .input('reten_tercero', sql.Bit, 0)
                        .input('numero_expediente', sql.Char(15), '               ')
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saCobroRetenIvaReng (
                                reng_num, rowguid_reng_cob, rif_contribuyente, periodo_impositivo, fecha_documento,
                                tipo_operacion, tipo_documento, rif_comprador, numero_documento, numero_control_documento,
                                monto_documento, base_imponible, monto_ret_imp, numero_documento_afectado, num_comprobante,
                                monto_excento, alicuota, reten_tercero, numero_expediente, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @rowguid_reng_cob, @rif_contribuyente, @periodo_impositivo, @fecha_documento,
                                @tipo_operacion, @tipo_documento, @rif_comprador, @numero_documento, @numero_control_documento,
                                @monto_documento, @base_imponible, @monto_ret_imp, @numero_documento_afectado, @num_comprobante,
                                @monto_excento, @alicuota, @reten_tercero, @numero_expediente, @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID()
                            )
                        `);
                }

                if (adjustedMontoRetencion > 0) {
                    let islrNum = null;
                    try {
                        const islrRes = await transaction.request()
                            .input('sCo_Sucur', sql.Char(6), padProfit(sucuCode, 6))
                            .input('sCo_Consecutivo', sql.Char(16), padProfit('DOC_VEN_ISLR', 16))
                            .execute('pConsecutivoProximo');
                        islrNum = islrRes.recordset[0]?.ProximoConsecutivo?.trim();
                    } catch (err) {
                        const islrResGlobal = await transaction.request()
                            .input('sCo_Sucur', sql.Char(6), '')
                            .input('sCo_Consecutivo', sql.Char(16), padProfit('DOC_VEN_ISLR', 16))
                            .execute('pConsecutivoProximo');
                        islrNum = islrResGlobal.recordset[0]?.ProximoConsecutivo?.trim();
                    }

                    if (!islrNum) {
                        throw new Error('No se pudo obtener el próximo consecutivo para el documento ISLR.');
                    }

                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit('ISLR', 6))
                        .input('nro_doc', sql.Char(20), padProfit(islrNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                        .input('co_ven', sql.Char(6), padProfit(data.co_ven || defVen, 6))
                        .input('co_mone', sql.Char(6), padProfit(docMone, 6))
                        .input('tasa', sql.Decimal(21, 8), docTasa)
                        .input('observa', sql.VarChar(120), `COBRO N° ${cobNum}`)
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 0)
                        .input('nro_orig', sql.VarChar(20), cobNum)
                        .input('total_bruto', sql.Decimal(18, 2), adjustedMontoRetencion)
                        .input('total_neto', sql.Decimal(18, 2), adjustedMontoRetencion)
                        .input('saldo', sql.Decimal(18, 2), 0.00)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, '', @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0, 0
                            )
                        `);

                    // Insertar renglón de ISLR en saCobroDocReng para registrar la retención
                    const islrRengNum = nextRengNum++;
                    const islrRengGuidResult = await transaction.request().query('SELECT NEWID() AS guid');
                    const islrRengGuid = islrRengGuidResult.recordset[0].guid;

                    await transaction.request()
                        .input('reng_num', sql.Int, islrRengNum)
                        .input('cob_num', sql.Char(20), padProfit(cobNum, 20))
                        .input('co_tipo_doc', sql.Char(6), padProfit('ISLR', 6))
                        .input('nro_doc', sql.Char(20), padProfit(islrNum, 20))
                        .input('mont_cob', sql.Decimal(18, 2), adjustedMontoRetencion)
                        .input('rowguid_reng_ori', sql.UniqueIdentifier, lineGuid)
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('rowguid', sql.UniqueIdentifier, islrRengGuid)
                        .query(`
                            INSERT INTO saCobroDocReng (
                                reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                                dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                                rowguid_reng_ori, co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                                0.00, 0.00, 0.00, 0.00,
                                @rowguid_reng_ori, @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(), @rowguid
                            )
                        `);

                    // Insertar registro(s) detallado(s) en saCobroRentenReng (soporta múltiples conceptos por documento)
                    try {
                        const docRetList = (data.retenciones_islr || []).filter(r => r.nro_doc_asoc?.trim() === line.nro_doc?.trim());
                        if (docRetList.length > 0) {
                            for (let islrIdx = 0; islrIdx < docRetList.length; islrIdx++) {
                                const retItem = docRetList[islrIdx];
                                const coIslr = retItem.co_islr || '072';
                                const montoObj = Number(retItem.monto_obj || 0);
                                const montoReten = Number(retItem.monto_reten || (docRetList.length === 1 ? adjustedMontoRetencion : 0));
                                const porcRet = Number(retItem.porc_retn || 3);
                                const sustraendo = Number(retItem.sustraendo || 0);

                                await transaction.request()
                                    .input('reng_num', sql.Int, islrIdx + 1)
                                    .input('rowguid_reng_cob', sql.UniqueIdentifier, lineGuid)
                                    .input('co_islr', sql.Char(6), padProfit(coIslr, 6))
                                    .input('monto', sql.Decimal(18, 5), montoObj)
                                    .input('monto_reten', sql.Decimal(18, 5), montoReten)
                                    .input('monto_obj', sql.Decimal(18, 5), montoObj)
                                    .input('sustraendo', sql.Decimal(18, 5), sustraendo)
                                    .input('porc_retn', sql.Decimal(18, 5), porcRet)
                                    .input('automatica', sql.Bit, 0)
                                    .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                                    .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                                    .query(`
                                        INSERT INTO saCobroRentenReng (
                                            reng_num, rowguid_reng_cob, co_islr, monto, monto_reten,
                                            monto_obj, sustraendo, porc_retn, automatica, co_us_in,
                                            co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                                        ) VALUES (
                                            @reng_num, @rowguid_reng_cob, @co_islr, @monto, @monto_reten,
                                            @monto_obj, @sustraendo, @porc_retn, @automatica, @co_us_in,
                                            @co_sucu_in, GETDATE(), @co_us_in, @co_sucu_in, GETDATE(), NEWID()
                                        )
                                    `);
                            }
                        } else {
                            const coIslr = '072';
                            const montoObj = Number(docSaldo || adjustedMontoRetencion);
                            await transaction.request()
                                .input('reng_num', sql.Int, 1)
                                .input('rowguid_reng_cob', sql.UniqueIdentifier, lineGuid)
                                .input('co_islr', sql.Char(6), padProfit(coIslr, 6))
                                .input('monto', sql.Decimal(18, 5), montoObj)
                                .input('monto_reten', sql.Decimal(18, 5), adjustedMontoRetencion)
                                .input('monto_obj', sql.Decimal(18, 5), montoObj)
                                .input('sustraendo', sql.Decimal(18, 5), 0)
                                .input('porc_retn', sql.Decimal(18, 5), 3)
                                .input('automatica', sql.Bit, 0)
                                .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                                .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                                .query(`
                                    INSERT INTO saCobroRentenReng (
                                        reng_num, rowguid_reng_cob, co_islr, monto, monto_reten,
                                        monto_obj, sustraendo, porc_retn, automatica, co_us_in,
                                        co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                                    ) VALUES (
                                        @reng_num, @rowguid_reng_cob, @co_islr, @monto, @monto_reten,
                                        @monto_obj, @sustraendo, @porc_retn, @automatica, @co_us_in,
                                        @co_sucu_in, GETDATE(), @co_us_in, @co_sucu_in, GETDATE(), NEWID()
                                    )
                                `);
                        }
                    } catch (errIslrReng) {
                        console.warn('[COBROS] Error insertando saCobroRentenReng:', errIslrReng.message);
                    }
                }

                insertedRenglones.push({
                    co_tipo_doc: line.co_tipo_doc,
                    nro_doc: line.nro_doc,
                    rowguid: lineGuid
                });

                // 3.2 Generar Ajuste Positivo Automático (AJPA) o Negativo Automático (AJNA) por diferencial cambiario (SOLO facturas)
                if (generarDiferencial && isFactura && Math.abs(diffBs) > 0.01) {
                    const isDebit = diffBs > 0;
                    const diffDocType = isDebit ? 'AJPA' : 'AJNA';
                    const consecName = isDebit ? 'DOC_VEN_AJPA' : 'DOC_VEN_AJNA';
                    const tipoSerieDiff = isDebit ? 'V013' : 'V011';

                    // Obtener correlativo con prefijo de saSerieTipo
                    const corrDiff = await getProximoConsecutivo({
                        runner: transaction,
                        co_tipo_serie: tipoSerieDiff,
                        co_consecutivos: [consecName],
                        co_sucur: sucuCode,
                        table: 'saDocumentoVenta',
                        col: 'nro_doc',
                        filter_col: 'co_tipo_doc',
                        filter_val: diffDocType
                    });
                    const diffDocNum = corrDiff.docNum;

                    // Insertar AJPA o AJNA en saDocumentoVenta
                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit(diffDocType, 6))
                        .input('nro_doc', sql.Char(20), padProfit(diffDocNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(docCoCli, 16))
                        .input('co_ven', sql.Char(6), padProfit(docCoVen, 6))
                        .input('co_mone', sql.Char(6), padProfit('BS', 6))
                        .input('tasa', sql.Decimal(21, 8), 1.00)
                        .input('observa', sql.VarChar(120), (`Diferencial Cambiario COBRO N° ${cobNum} ${line.nro_doc.trim()}`).substring(0, 120))
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 2)
                        .input('nro_orig', sql.VarChar(20), cobNum)
                        .input('total_bruto', sql.Decimal(18, 2), Math.abs(diffBs))
                        .input('total_neto', sql.Decimal(18, 2), Math.abs(diffBs))
                        .input('saldo', sql.Decimal(18, 2), 0.00)
                        .input('fecha_cobro', sql.VarChar(10), cobroFechaStr)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca, tipo_imp
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                @fecha_cobro, @fecha_cobro, @fecha_cobro, 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, NULL, @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0.00, 0.00, '7'
                            )
                        `);

                    // Insertar renglón en saCobroDocReng enlazado al renglón de la factura mediante rowguid_reng_ori y tipo_origen = 2
                    const diffRengNum = nextRengNum++;
                    const diffRengGuidResult = await transaction.request().query('SELECT NEWID() AS guid');
                    const diffRengGuid = diffRengGuidResult.recordset[0].guid;

                    await transaction.request()
                        .input('reng_num', sql.Int, diffRengNum)
                        .input('cob_num', sql.Char(20), padProfit(cobNum, 20))
                        .input('co_tipo_doc', sql.Char(6), padProfit(diffDocType, 6))
                        .input('nro_doc', sql.Char(20), padProfit(diffDocNum, 20))
                        .input('mont_cob', sql.Decimal(18, 2), Math.abs(diffBs))
                        .input('rowguid_reng_ori', sql.UniqueIdentifier, lineGuid)
                        .input('tipo_origen', sql.Int, 2)
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('rowguid', sql.UniqueIdentifier, diffRengGuid)
                        .query(`
                            INSERT INTO saCobroDocReng (
                                reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                                dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                                rowguid_reng_ori, tipo_origen,
                                co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                                0.00, 0.00, 0.00, 0.00,
                                @rowguid_reng_ori, @tipo_origen,
                                @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(), @rowguid
                            )
                        `);
                }
            }

            // 3.3 Procesar Ajuste por Saldo a Favor / Diferencia del Cliente (AJNM o AJPM)
            if (!isDirectAdvance && data.ajuste_diferencia && (data.ajuste_diferencia.tipo === 'AJNM' || data.ajuste_diferencia.tipo === 'AJPM')) {
                const ajTipo = data.ajuste_diferencia.tipo;
                const ajMontoBs = Math.abs(Number(data.ajuste_diferencia.monto_bs) || 0);

                // Validaciones de integridad contable simétricas:
                // 1. No generar AJNM si ya hay documentos de crédito seleccionados (N/CR, AJNM, AJNA, ADEL)
                const hasExistingCreditDoc = renglonesInput.some(r => {
                    const t = (r.co_tipo_doc || '').trim().toUpperCase();
                    return ['N/CR', 'NCR', 'AJNM', 'AJNA', 'ADEL'].includes(t);
                });
                // 2. No generar AJPM si ya hay documentos de ajuste positivo seleccionados (AJPM, AJPA)
                const hasExistingPosAdj = renglonesInput.some(r => {
                    const t = (r.co_tipo_doc || '').trim().toUpperCase();
                    return ['AJPM', 'AJPA'].includes(t);
                });

                if (ajTipo === 'AJNM' && hasExistingCreditDoc) {
                    console.warn(`[COBROS] Omitiendo generación de AJNM: El cobro ya incluye documentos de crédito (N/CR / Anticipo).`);
                } else if (ajTipo === 'AJPM' && hasExistingPosAdj) {
                    console.warn(`[COBROS] Omitiendo generación de AJPM: El cobro ya incluye documentos de ajuste positivo (AJPM / AJPA).`);
                } else if (ajMontoBs > 0.01) {
                    const isNeg = ajTipo === 'AJNM';
                    const tipoSerie = isNeg ? 'V012' : 'V014';
                    const consecName = isNeg ? 'DOC_VEN_AJNM' : 'DOC_VEN_AJPM';

                    const corrAj = await getProximoConsecutivo({
                        runner: transaction,
                        co_tipo_serie: tipoSerie,
                        co_consecutivos: [consecName],
                        co_sucur: sucuCode,
                        table: 'saDocumentoVenta',
                        col: 'nro_doc'
                    });
                    const ajDocNum = corrAj.docNum;
                    const ajSaldo = isNeg ? ajMontoBs : 0.00;
                    const ajObserva = (isNeg 
                        ? `ANTICIPO POR SALDO A FAVOR EN COBRO N° ${cobNum}`
                        : `REINTEGRO / VUELTO EN COBRO N° ${cobNum}`
                    ).substring(0, 120);

                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit(ajTipo, 6))
                        .input('nro_doc', sql.Char(20), padProfit(ajDocNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                        .input('co_ven', sql.Char(6), padProfit(data.co_ven || '01', 6))
                        .input('co_mone', sql.Char(6), padProfit(data.co_mone || 'USD', 6))
                        .input('tasa', sql.Decimal(21, 8), data.tasa || 1.00)
                        .input('observa', sql.VarChar(120), ajObserva)
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 0)
                        .input('nro_orig', sql.VarChar(20), cobNum)
                        .input('total_bruto', sql.Decimal(18, 2), ajMontoBs)
                        .input('total_neto', sql.Decimal(18, 2), ajMontoBs)
                        .input('saldo', sql.Decimal(18, 2), ajSaldo)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, @nro_doc, @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0.00, 0.00
                            )
                        `);

                    const ajRengNum = nextRengNum++;
                    const ajRengGuidResult = await transaction.request().query('SELECT NEWID() AS guid');
                    const ajRengGuid = ajRengGuidResult.recordset[0].guid;

                    // En Profit Plus (pValidarSaldoDocumentoVenta / VALCON), SaldoReal = total_neto - SUM(saCobroDocReng.mont_cob).
                    // Para anticipos a favor del cliente (AJNM, isNeg = true), el renglón enlace en el cobro de origen
                    // se registra con mont_cob = 0.00 (igual que ADEL en Profit), evitando que VALCON ponga su saldo en 0.
                    const ajRengMontCob = isNeg ? 0.00 : ajMontoBs;

                    await transaction.request()
                        .input('reng_num', sql.Int, ajRengNum)
                        .input('cob_num', sql.Char(20), padProfit(cobNum, 20))
                        .input('co_tipo_doc', sql.Char(6), padProfit(ajTipo, 6))
                        .input('nro_doc', sql.Char(20), padProfit(ajDocNum, 20))
                        .input('mont_cob', sql.Decimal(18, 2), ajRengMontCob)
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('rowguid', sql.UniqueIdentifier, ajRengGuid)
                        .query(`
                            INSERT INTO saCobroDocReng (
                                reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                                dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                                co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                                0.00, 0.00, 0.00, 0.00,
                                @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(), @rowguid
                            )
                        `);

                    console.log(`[COBROS] Ajuste ${ajTipo} ${ajDocNum} (${ajMontoBs} Bs) registrado exitosamente.`);
                }
            }

            // 3.4 Anticipo Directo de Cliente (AJNM sin documento factura previo)
            let createdAdvanceDoc = null;
            if (isDirectAdvance) {
                const advMontoBs = Math.round(totalFormasPagoBs * 100) / 100;
                if (advMontoBs > 0.01) {
                    let ajDocNum = null;
                    for (let attempt = 0; attempt < 10; attempt++) {
                        const corrAj = await getProximoConsecutivo({
                            runner: transaction,
                            co_tipo_serie: 'V012',
                            co_consecutivos: ['DOC_VEN_AJNM'],
                            co_sucur: sucuCode,
                            table: 'saDocumentoVenta',
                            col: 'nro_doc'
                        });
                        const candidate = String(corrAj.docNum || '').trim();
                        if (!candidate) continue;
                        const chk = await transaction.request()
                            .input('nro_doc', sql.Char(20), padProfit(candidate, 20))
                            .query(`
                                SELECT 1 AS ex
                                FROM saDocumentoVenta
                                WHERE LTRIM(RTRIM(co_tipo_doc)) = 'AJNM'
                                  AND LTRIM(RTRIM(nro_doc)) = LTRIM(RTRIM(@nro_doc))
                            `);
                        if (chk.recordset.length === 0) {
                            ajDocNum = candidate;
                            break;
                        }
                    }
                    if (!ajDocNum) {
                        throw new Error('No se pudo asignar un número único de AJNM para el anticipo.');
                    }

                    const advObserva = String(data.observa_anticipo || data.descrip || `ANTICIPO DE CLIENTE COBRO N° ${cobNum}`).trim().substring(0, 120);

                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit('AJNM', 6))
                        .input('nro_doc', sql.Char(20), padProfit(ajDocNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                        .input('co_ven', sql.Char(6), padProfit(effectiveCoVen || '01', 6))
                        .input('co_mone', sql.Char(6), padProfit(collectionMone, 6))
                        .input('tasa', sql.Decimal(21, 8), Number(data.tasa || 1))
                        .input('observa', sql.VarChar(120), advObserva)
                        .input('fec_doc', sql.SmallDateTime, tsDate)
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 0)
                        .input('nro_orig', sql.VarChar(20), cobNum)
                        .input('total_bruto', sql.Decimal(18, 2), advMontoBs)
                        .input('total_neto', sql.Decimal(18, 2), advMontoBs)
                        .input('saldo', sql.Decimal(18, 2), advMontoBs)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                @fec_doc, @fec_doc, @fec_doc, 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, @nro_doc, @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0.00, 0.00
                            )
                        `);

                    const advRengNum = nextRengNum++;
                    const advRengGuidResult = await transaction.request().query('SELECT NEWID() AS guid');
                    const advRengGuid = advRengGuidResult.recordset[0].guid;

                    // En Profit Plus (pValidarSaldoDocumentoVenta / VALCON), SaldoReal = total_neto - SUM(saCobroDocReng.mont_cob).
                    // El renglón enlace del anticipo generado debe ir con mont_cob = 0.00 para mantener saldo 100% disponible.
                    await transaction.request()
                        .input('reng_num', sql.Int, advRengNum)
                        .input('cob_num', sql.Char(20), padProfit(cobNum, 20))
                        .input('co_tipo_doc', sql.Char(6), padProfit('AJNM', 6))
                        .input('nro_doc', sql.Char(20), padProfit(ajDocNum, 20))
                        .input('mont_cob', sql.Decimal(18, 2), 0.00)
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('rowguid', sql.UniqueIdentifier, advRengGuid)
                        .query(`
                            INSERT INTO saCobroDocReng (
                                reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                                dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                                co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                                0.00, 0.00, 0.00, 0.00,
                                @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(), @rowguid
                            )
                        `);

                    createdAdvanceDoc = {
                        co_tipo_doc: 'AJNM',
                        nro_doc: ajDocNum,
                        saldo: advMontoBs
                    };

                    console.log(`✨ [COBROS] Anticipo directo AJNM ${ajDocNum} (${advMontoBs} Bs) generado para cobro ${cobNum}`);
                }
            }

            // Usar la caja '02' (Bolívares) por defecto para el renglón dummy de cobro neto a 0,00
            const dummyCaja = '02';

            const validFormasPago = (data.formas_pago || []).filter(tp => Number(tp.mont_doc || 0) > 0);
            const activeFormasPago = validFormasPago.length > 0
                ? validFormasPago
                : [{
                    forma_pag: 'EF',
                    cod_caja: dummyCaja,
                    cod_cta: null,
                    co_ban: null,
                    co_tar: null,
                    num_doc: null,
                    mont_doc: 0,
                    fecha_che: null
                  }];

            const touchedBankAccounts = new Set();
            const movsBanco = [];
            const movsCaja = [];

            // 4. Insertar Formas de Pago (saCobroTPReng) y crear movimientos en Caja/Banco
            for (let i = 0; i < activeFormasPago.length; i++) {
                const tp = activeFormasPago[i];
                const rengNum = i + 1;
                let movNumC = null;
                let movNumB = null;
                const tpFechaChe = parseLocalNoonDate(tp.fecha_che, tsDate);
                const safeDocNum = String(tp.num_doc || '').trim().substring(0, 20);
                const isBankForma = tp.forma_pag === 'TE' || tp.forma_pag === 'DP' || tp.forma_pag === 'CH' || tp.forma_pag === 'TP';

                if (tp.forma_pag === 'EF' || tp.forma_pag === 'TJ' || tp.forma_pag === 'CT') {
                    // Obtener la moneda de la caja
                    let isUSDcaja = false;
                    const resCajaInfo = await transaction.request()
                        .input('codCaja', sql.Char(6), padProfit(tp.cod_caja, 6))
                        .query('SELECT RTRIM(co_mone) AS co_mone FROM saCaja WHERE cod_caja = @codCaja');
                    if (resCajaInfo.recordset[0] && resCajaInfo.recordset[0].co_mone !== 'BS' && resCajaInfo.recordset[0].co_mone !== 'VES') {
                        isUSDcaja = true;
                    }

                    const rate = Number(data.tasa || 1);
                    const rawMonto = Number(tp.mont_doc);
                    const finalMontoCaja = isUSDcaja ? Math.round((rawMonto / rate) * 100) / 100 : rawMonto;

                    if (finalMontoCaja > 0) {
                        // Generar correlativo de movimiento de Caja (MOVC_NUM)
                        const corrCaja = await getProximoConsecutivo({
                            runner: transaction,
                            co_tipo_serie: 'B001',
                            co_consecutivos: ['MOVC_NUM', 'B001'],
                            co_sucur: sucuCode,
                            table: 'saMovimientoCaja',
                            col: 'mov_num'
                        });
                        movNumC = corrCaja.docNum;

                        // Crear Movimiento de Caja
                        const rMovC = new sql.Request(transaction);
                        rMovC.input('sMov_Num', sql.Char(20), padProfit(movNumC, 20));
                        rMovC.input('sdFecha', sql.SmallDateTime, tsDate);
                        rMovC.input('sDescrip', sql.VarChar(60), (`${isDirectAdvance ? 'ANTICIPO' : 'INGR. COBRO'} ${cobNum} - ${data.co_cli}`).substring(0, 60));
                        rMovC.input('sCod_Caja', sql.Char(6), padProfit(tp.cod_caja, 6));
                        rMovC.input('deTasa', sql.Decimal(21, 8), isUSDcaja ? rate : 1);
                        rMovC.input('sTipo_Mov', sql.Char(2), 'I');
                        rMovC.input('sForma_Pag', sql.Char(2), tp.forma_pag);
                        rMovC.input('sNum_Pago', sql.VarChar(20), safeDocNum || null);
                        rMovC.input('sCo_Ban', sql.Char(6), tp.co_ban ? padProfit(tp.co_ban, 6) : null);
                        rMovC.input('sCo_Tar', sql.Char(6), tp.co_tar ? padProfit(tp.co_tar, 6) : null);
                        rMovC.input('sCo_Cta_Ingr_Egr', sql.Char(20), padProfit(defCtaIE, 20));
                        rMovC.input('deMonto', sql.Decimal(18, 2), finalMontoCaja);
                        rMovC.input('bSaldo_Ini', sql.Bit, 0);
                        rMovC.input('sOrigen', sql.Char(3), 'COB');
                        rMovC.input('sDoc_Num', sql.VarChar(20), cobNum.substring(0, 20));
                        rMovC.input('sDep_Num', sql.VarChar(20), null);
                        rMovC.input('bAnulado', sql.Bit, 0);
                        rMovC.input('bDepositado', sql.Bit, 0);
                        rMovC.input('bConciliado', sql.Bit, 0);
                        rMovC.input('bTransferido', sql.Bit, 0);
                        rMovC.input('sdFecha_Che', sql.SmallDateTime, tsDate);
                        rMovC.input('sCo_Us_In', sql.Char(6), padProfit(auditUser, 6));
                        rMovC.input('sCo_Sucu_In', sql.Char(6), padProfit(sucuCode, 6));
                        rMovC.input('sRevisado', sql.Char(1), null);
                        rMovC.input('sTrasnfe', sql.Char(1), null);

                        await rMovC.execute('pInsertarMovimientoCaja');
                        movsCaja.push({
                            mov_num: movNumC,
                            cod_caja: String(tp.cod_caja || '').trim(),
                            forma_pag: tp.forma_pag,
                            monto: finalMontoCaja
                        });
                    }

                } else if (isBankForma) {
                    // Obtener la moneda de la cuenta bancaria
                    let isUSDcuenta = false;
                    const resCtaInfo = await transaction.request()
                        .input('codCta', sql.Char(6), padProfit(tp.cod_cta, 6))
                        .query('SELECT RTRIM(co_mone) AS co_mone FROM saCuentaBancaria WHERE cod_cta = @codCta');
                    if (resCtaInfo.recordset[0] && resCtaInfo.recordset[0].co_mone !== 'BS' && resCtaInfo.recordset[0].co_mone !== 'VES') {
                        isUSDcuenta = true;
                    }

                    const rate = Number(data.tasa || 1);
                    const rawMonto = Number(tp.mont_doc);
                    const finalMontoBanco = isUSDcuenta ? Math.round((rawMonto / rate) * 100) / 100 : rawMonto;

                    if (finalMontoBanco > 0) {
                        // Generar correlativo de movimiento de Banco (MOVB_NUM / B002)
                        const corrBanco = await getProximoConsecutivo({
                            runner: transaction,
                            co_tipo_serie: 'B002',
                            co_consecutivos: ['MOVB_NUM', 'B002'],
                            co_sucur: sucuCode,
                            table: 'saMovimientoBanco',
                            col: 'mov_num'
                        });
                        movNumB = corrBanco.docNum;

                        // Tipo de operación para el banco (en cobros, transferencia es ingreso 'TP')
                        let tipoOp = 'TP';
                        if (tp.forma_pag === 'DP') tipoOp = 'DP'; // Depósito
                        if (tp.forma_pag === 'CH') tipoOp = 'CH'; // Cheque

                        // Crear Movimiento de Banco
                        const rMovB = new sql.Request(transaction);
                        rMovB.input('sMov_Num', sql.Char(20), padProfit(movNumB, 20));
                        rMovB.input('sDescrip', sql.VarChar(160), (`${isDirectAdvance ? 'ANTICIPO' : 'INGR. COBRO'} ${cobNum} - ${data.co_cli}`).substring(0, 160));
                        rMovB.input('sCod_Cta', sql.Char(6), padProfit(tp.cod_cta, 6));
                        rMovB.input('sdFecha', sql.SmallDateTime, tpFechaChe);
                        rMovB.input('deTasa', sql.Decimal(21, 8), isUSDcuenta ? rate : 1);
                        rMovB.input('sTipo_Op', sql.Char(2), tipoOp);
                        rMovB.input('sDoc_Num', sql.VarChar(20), safeDocNum);
                        rMovB.input('deMonto', sql.Decimal(18, 2), finalMontoBanco);
                        rMovB.input('sCo_Cta_Ingr_Egr', sql.Char(20), padProfit(defCtaIE, 20));
                        rMovB.input('sOrigen', sql.Char(3), 'COB');
                        rMovB.input('sCob_Pag', sql.Char(20), padProfit(cobNum, 20));
                        rMovB.input('deIDB', sql.Decimal(18, 2), 0.00);
                        rMovB.input('sDep_Num', sql.Char(20), null);
                        rMovB.input('bAnulado', sql.Bit, 0);
                        rMovB.input('bSaldo_Ini', sql.Bit, 0);
                        rMovB.input('bConciliado', sql.Bit, 0);
                        rMovB.input('bOri_Dep', sql.Bit, 0);
                        rMovB.input('iDep_Con', sql.Int, 0);
                        rMovB.input('sCod_IngBen', sql.Char(6), null);
                        rMovB.input('sdFecha_Che', sql.SmallDateTime, tpFechaChe);
                        rMovB.input('sCo_Us_In', sql.Char(6), padProfit(auditUser, 6));
                        rMovB.input('sCo_Sucu_In', sql.Char(6), padProfit(sucuCode, 6));
                        rMovB.input('sRevisado', sql.Char(1), null);
                        rMovB.input('sTrasnfe', sql.Char(1), null);

                        await rMovB.execute('pInsertarMovimientoBanco');
                        const cleanCta = String(tp.cod_cta || '').trim();
                        if (cleanCta) {
                            touchedBankAccounts.add(cleanCta);
                        }
                        movsBanco.push({
                            mov_num: movNumB,
                            cod_cta: cleanCta,
                            tipo_op: tipoOp,
                            monto: finalMontoBanco
                        });
                    }
                }

                // Insertar renglón de forma de pago del cobro
                await transaction.request()
                    .input('reng_num', sql.Int, rengNum)
                    .input('cob_num', sql.Char(20), padProfit(cobNum, 20))
                    .input('co_tar', sql.Char(6), tp.co_tar ? padProfit(tp.co_tar, 6) : null)
                    .input('co_ban', sql.Char(6), tp.co_ban ? padProfit(tp.co_ban, 6) : null)
                    .input('forma_pag', sql.Char(2), tp.forma_pag === 'TE' ? 'TP' : tp.forma_pag) // Profit nativamente usa 'TP' para Transferencia
                    .input('cod_cta', sql.Char(6), tp.cod_cta ? padProfit(tp.cod_cta, 6) : null)
                    .input('cod_caja', sql.Char(6), tp.cod_caja ? padProfit(tp.cod_caja, 6) : null)
                    .input('mov_num_c', sql.Char(20), movNumC ? padProfit(movNumC, 20) : null)
                    .input('mov_num_b', sql.Char(20), movNumB ? padProfit(movNumB, 20) : null)
                    .input('num_doc', sql.Char(20), isBankForma ? padProfit(safeDocNum, 20) : (safeDocNum ? padProfit(safeDocNum, 20) : null))
                    .input('mont_doc', sql.Decimal(18, 2), Number(tp.mont_doc))
                    .input('fecha_che', sql.SmallDateTime, tpFechaChe)
                    .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                    .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                    .query(`
                        INSERT INTO saCobroTPReng (
                            reng_num, cob_num, co_tar, co_ban, forma_pag, cod_cta, cod_caja, co_vale,
                            mov_num_c, mov_num_b, num_doc, devuelto, mont_doc, fecha_che,
                            co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo,
                            trasnfe, revisado, rowguid
                        ) VALUES (
                            @reng_num, @cob_num, @co_tar, @co_ban, @forma_pag, @cod_cta, @cod_caja, NULL,
                            @mov_num_c, @mov_num_b, @num_doc, 0, @mont_doc, @fecha_che,
                            @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(),
                            NULL, NULL, NEWID()
                        )
                    `);
            }

            for (const cta of touchedBankAccounts) {
                await syncSaldoBanco(transaction, cta);
            }

            await transaction.commit();
            return {
                success: true,
                doc_num: cobNum,
                ...(createdAdvanceDoc ? { advance_doc: createdAdvanceDoc } : {}),
                ...(movsBanco.length > 0 ? { mov_ban: movsBanco[0].mov_num, movs_banco: movsBanco } : {}),
                ...(movsCaja.length > 0 ? { mov_caja: movsCaja[0].mov_num, movs_caja: movsCaja } : {})
            };

        } catch (err) {
            if (transaction._aborted === false) await transaction.rollback();
            throw err;
        }
    });

    return writeResponse(res, outcome);
});

// --- EDITAR COBRO (ACTUALIZAR ABONOS, RETENCIONES E INSTRUMENTOS) ---
router.put('/:cob_num', async (req, res) => {
    const { cob_num } = req.params;
    const data = req.body;
    const isDirectAdvance = Boolean(data.is_advance);
    const renglonesInput = Array.isArray(data.renglones) ? data.renglones : [];

    if (!data.co_cli || (!isDirectAdvance && !Array.isArray(data.renglones))) {
        return res.status(400).json({ success: false, message: 'Campos obligatorios: co_cli, renglones' });
    }
    if (isDirectAdvance) {
        const fpTotal = (Array.isArray(data.formas_pago) ? data.formas_pago : [])
            .reduce((acc, fp) => acc + Math.abs(Number(fp.mont_doc || fp.monto || 0)), 0);
        if (fpTotal <= 0.01) {
            return res.status(400).json({ success: false, message: 'El anticipo debe incluir al menos un instrumento de pago con monto mayor a 0.' });
        }
    }

    const outcome = await executeWrite(req.query.sede || null, req.sqlAuth, async (pool, srv) => {
        const configuredCtaIE = (data.co_cta_ingr_egr || srv.sql_config?.profit_defaults?.default_cta_ingr_egr || srv.profit_defaults?.default_cta_ingr_egr || '').trim();

        const [resVen, resSucu, resCtaIE] = await Promise.all([
            pool.request().query(`SELECT TOP 1 RTRIM(co_ven) AS co_ven FROM saVendedor`),
            pool.request().query(`SELECT TOP 1 RTRIM(co_sucur) AS co_sucur FROM saSucursal`),
            pool.request().query(`
                SELECT TOP 1 RTRIM(co_cta_ingr_egr) AS co_cta_ingr_egr 
                FROM saCuentaIngEgr 
                ORDER BY 
                    CASE 
                        WHEN RTRIM(co_cta_ingr_egr) = '${configuredCtaIE.replace(/'/g, "''")}' THEN 0 
                        WHEN RTRIM(co_cta_ingr_egr) = 'I-001' THEN 1 
                        WHEN RTRIM(co_cta_ingr_egr) = '01' THEN 2 
                        ELSE 3 
                    END
            `)
        ]);

        const defVen = resVen.recordset[0]?.co_ven || '01';
        const defSucu = resSucu.recordset[0]?.co_sucur || '01';
        const defCtaIE = resCtaIE.recordset[0]?.co_cta_ingr_egr || configuredCtaIE || 'I-001';

        const auditUser = (req.profitUser || req.sqlAuth?.user || 'API').substring(0, 10).toUpperCase();
        const generarDiferencial = data.generar_diferencial !== false && data.aplicar_diferencial !== false;

        const branchCodes = srv.profit_branch_codes || [];
        const defaultCodeObj = branchCodes.find(b => b.is_default === true) || branchCodes[0] || { code: defSucu };
        const sucuCode = defaultCodeObj.code;

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            const cobNum = padProfit(cob_num, 20);

            // 1. Verificar existencia y estado del cobro
            const resStatus = await transaction.request()
                .input('cob_num', sql.Char(20), cobNum)
                .query(`SELECT anulado, LTRIM(RTRIM(co_cli)) AS co_cli, fecha, LTRIM(RTRIM(co_us_in)) AS co_us_in, LTRIM(RTRIM(co_sucu_in)) AS co_sucu_in, fe_us_in FROM saCobro WHERE cob_num = @cob_num`);
            
            const cobRecord = resStatus.recordset[0];
            if (!cobRecord) {
                throw new Error(`El cobro N° ${cob_num} no existe.`);
            }
            if (cobRecord.anulado) {
                throw new Error(`El cobro N° ${cob_num} se encuentra anulado y no se puede editar.`);
            }
            const originalCobDate = cobRecord.fecha;
            const cobroFechaStr = (data.fecha && String(data.fecha).match(/^\d{4}-\d{2}-\d{2}$/)) 
                ? String(data.fecha).trim() 
                : (cobRecord.fecha ? new Date(cobRecord.fecha).toISOString().split('T')[0] : new Date().toISOString().split('T')[0]);
            const tsDate = new Date(`${cobroFechaStr}T12:00:00`);

            // 2. Verificar conciliación de movimientos de banco y caja
            const resCtaMoviCheck = await transaction.request()
                .input('cob_num', sql.Char(20), cobNum)
                .query(`
                    SELECT COUNT(*) AS reconciled 
                    FROM saMovimientoBanco 
                    WHERE mov_num IN (SELECT RTRIM(mov_num_b) FROM saCobroTPReng WHERE cob_num = @cob_num) 
                      AND LTRIM(RTRIM(tipo_op)) IN ('DP', 'CH', 'TR', 'TP') 
                      AND conciliado = 1
                `);
            const resCajaMoviCheck = await transaction.request()
                .input('cob_num', sql.Char(20), cobNum)
                .query(`
                    SELECT COUNT(*) AS reconciled 
                    FROM saMovimientoCaja 
                    WHERE mov_num IN (SELECT RTRIM(mov_num_c) FROM saCobroTPReng WHERE cob_num = @cob_num) 
                      AND LTRIM(RTRIM(tipo_mov)) = 'I' 
                      AND (depositado = 1 OR transferido = 1)
                `);

            if (resCtaMoviCheck.recordset[0].reconciled > 0 || resCajaMoviCheck.recordset[0].reconciled > 0) {
                throw new Error(`El cobro N° ${cob_num} posee movimientos conciliados en banco o caja y no puede ser editado.`);
            }

            // 2.1 Verificar si el cobro generó un anticipo (AJNM/ADEL) y si ya fue consumido en otro documento
            const resExistingAdv = await transaction.request()
                .input('cob_num', sql.Char(20), cobNum)
                .query(`
                    SELECT LTRIM(RTRIM(dv.co_tipo_doc)) AS co_tipo_doc,
                           LTRIM(RTRIM(dv.nro_doc)) AS nro_doc,
                           ISNULL(dv.total_neto, 0) AS total_neto,
                           ISNULL(dv.saldo, 0) AS saldo
                    FROM saDocumentoVenta dv
                    WHERE LTRIM(RTRIM(ISNULL(dv.doc_orig, ''))) IN ('', 'COBRO', 'COB', 'COBR')
                      AND LTRIM(RTRIM(ISNULL(dv.nro_orig, ''))) = LTRIM(RTRIM(@cob_num))
                      AND LTRIM(RTRIM(dv.co_tipo_doc)) IN ('AJNM', 'ADEL')
                      AND dv.anulado = 0
                `);
            const existingAdvanceDocs = resExistingAdv.recordset || [];
            if (isDirectAdvance) {
                const resNonAdvReng = await transaction.request()
                    .input('cob_num', sql.Char(20), cobNum)
                    .query(`
                        SELECT TOP 1 LTRIM(RTRIM(co_tipo_doc)) AS co_tipo_doc, LTRIM(RTRIM(nro_doc)) AS nro_doc
                        FROM saCobroDocReng
                        WHERE cob_num = @cob_num
                          AND LTRIM(RTRIM(co_tipo_doc)) NOT IN ('AJNM', 'ADEL')
                    `);
                if (resNonAdvReng.recordset.length > 0) {
                    throw new Error(`El cobro N° ${cob_num} amortiza otros documentos (${resNonAdvReng.recordset[0].co_tipo_doc} ${resNonAdvReng.recordset[0].nro_doc}); edítelo desde Historial de Cobros.`);
                }
            }
            for (const adv of existingAdvanceDocs) {
                const totalNetoAdv = Number(adv.total_neto || 0);
                const saldoAdv = Number(adv.saldo || 0);
                if (totalNetoAdv > 0 && saldoAdv < totalNetoAdv - 0.01) {
                    throw new Error(`El anticipo ${adv.co_tipo_doc} N° ${adv.nro_doc} ya fue consumido parcial o totalmente en otro documento y no puede ser editado.`);
                }
                const resAdvUsed = await transaction.request()
                    .input('co_tipo_doc', sql.Char(6), padProfit(adv.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(adv.nro_doc, 20))
                    .input('cob_num', sql.Char(20), cobNum)
                    .query(`
                        SELECT TOP 1 LTRIM(RTRIM(r.cob_num)) AS cob_num
                        FROM saCobroDocReng r
                        INNER JOIN saCobro c ON c.cob_num = r.cob_num
                        WHERE LTRIM(RTRIM(r.co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                          AND LTRIM(RTRIM(r.nro_doc)) = LTRIM(RTRIM(@nro_doc))
                          AND c.anulado = 0
                          AND LTRIM(RTRIM(r.cob_num)) <> LTRIM(RTRIM(@cob_num))
                          AND ABS(ISNULL(r.mont_cob, 0)) > 0.001
                    `);
                if (resAdvUsed.recordset.length > 0) {
                    throw new Error(`El anticipo ${adv.co_tipo_doc} N° ${adv.nro_doc} ya fue aplicado en el cobro N° ${resAdvUsed.recordset[0].cob_num} y no puede ser editado.`);
                }
            }

            const isAdvanceUpdate = isDirectAdvance || (existingAdvanceDocs.length > 0 && renglonesInput.length === 0);
            const touchedBankAccounts = new Set();
            const movsBanco = [];
            const movsCaja = [];

            // 3. Reversar saldos de las facturas/documentos originales amortizados (excluyendo los generados por el mismo cobro)
            const resOldReng = await transaction.request()
                .input('cob_num', sql.Char(20), cobNum)
                .query(`
                    SELECT LTRIM(RTRIM(r.co_tipo_doc)) AS co_tipo_doc, LTRIM(RTRIM(r.nro_doc)) AS nro_doc, r.mont_cob
                    FROM saCobroDocReng r
                    LEFT JOIN saDocumentoVenta d ON LTRIM(RTRIM(r.co_tipo_doc)) = LTRIM(RTRIM(d.co_tipo_doc))
                                                AND LTRIM(RTRIM(r.nro_doc)) = LTRIM(RTRIM(d.nro_doc))
                    WHERE r.cob_num = @cob_num 
                      AND LTRIM(RTRIM(r.co_tipo_doc)) IN ('FACT', 'NDEB', 'N/DB', 'GIRO', 'AJPA', 'AJPM', 'N/CR', 'AJNA', 'AJNM', 'ADEL')
                      AND NOT (d.doc_orig = 'COBRO' AND LTRIM(RTRIM(d.nro_orig)) = LTRIM(RTRIM(@cob_num)))
                `);

            for (const oldDoc of resOldReng.recordset) {
                await transaction.request()
                    .input('co_tipo_doc', sql.Char(6), padProfit(oldDoc.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(oldDoc.nro_doc, 20))
                    .input('mont_cob', sql.Decimal(18, 2), oldDoc.mont_cob)
                    .query(`
                        UPDATE saDocumentoVenta
                        SET saldo = saldo + @mont_cob, fe_us_mo = GETDATE()
                        WHERE LTRIM(RTRIM(co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                          AND LTRIM(RTRIM(nro_doc)) = LTRIM(RTRIM(@nro_doc))
                    `);

                if (oldDoc.co_tipo_doc === 'FACT') {
                    await transaction.request()
                        .input('nro_doc', sql.Char(20), padProfit(oldDoc.nro_doc, 20))
                        .input('mont_cob', sql.Decimal(18, 2), oldDoc.mont_cob)
                        .query(`
                            UPDATE saFacturaVenta
                            SET saldo = saldo + @mont_cob, fe_us_mo = GETDATE()
                            WHERE LTRIM(RTRIM(doc_num)) = LTRIM(RTRIM(@nro_doc))
                        `);
                }
            }

            // 4. Eliminar movimientos de Caja y Banco asociados
            const resOldTP = await transaction.request()
                .input('cob_num', sql.Char(20), cobNum)
                .query(`SELECT RTRIM(mov_num_c) AS mov_num_c, RTRIM(mov_num_b) AS mov_num_b, RTRIM(cod_cta) AS cod_cta FROM saCobroTPReng WHERE cob_num = @cob_num`);

            for (const oldTP of resOldTP.recordset) {
                if (oldTP.mov_num_c) {
                    await transaction.request()
                        .input('mov_num_c', sql.Char(20), padProfit(oldTP.mov_num_c, 20))
                        .query(`DELETE FROM saMovimientoCaja WHERE LTRIM(RTRIM(mov_num)) = LTRIM(RTRIM(@mov_num_c))`);
                }
                if (oldTP.mov_num_b) {
                    if (oldTP.cod_cta) {
                        touchedBankAccounts.add(String(oldTP.cod_cta).trim());
                    }
                    await transaction.request()
                        .input('mov_num_b', sql.Char(20), padProfit(oldTP.mov_num_b, 20))
                        .query(`DELETE FROM saMovimientoBanco WHERE LTRIM(RTRIM(mov_num)) = LTRIM(RTRIM(@mov_num_b))`);
                }
            }

            // 5. Eliminar detalles de renglones viejos
            await transaction.request()
                .input('cob_num', sql.Char(20), cobNum)
                .query(`
                    DELETE FROM saCobroRetenIvaReng WHERE rowguid_reng_cob IN (SELECT rowguid FROM saCobroDocReng WHERE cob_num = @cob_num);
                    DELETE FROM saCobroRentenReng WHERE rowguid_reng_cob IN (SELECT rowguid FROM saCobroDocReng WHERE cob_num = @cob_num);
                    DELETE FROM saCobroDocReng WHERE cob_num = @cob_num;
                    DELETE FROM saCobroTPReng WHERE cob_num = @cob_num;
                `);

            // 6. Eliminar documentos de retención de IVA/ISLR o diferenciales asociados de saDocumentoVenta
            const resCobroDocs = await transaction.request()
                .input('cob_num', sql.Char(20), cobNum)
                .query(`
                    SELECT LTRIM(RTRIM(co_tipo_doc)) AS co_tipo_doc, LTRIM(RTRIM(nro_doc)) AS nro_doc
                    FROM saDocumentoVenta
                    WHERE doc_orig = 'COBRO' 
                      AND LTRIM(RTRIM(nro_orig)) = LTRIM(RTRIM(@cob_num)) 
                      AND LTRIM(RTRIM(co_tipo_doc)) IN ('IVAN', 'IVAP', 'ISLR', 'N/DB', 'NDEB', 'N/CR', 'AJPA', 'AJNA');

                    DELETE dvr
                    FROM saDocumentoVentaReng dvr
                    INNER JOIN saDocumentoVenta dv ON dvr.co_tipo_doc = dv.co_tipo_doc AND dvr.nro_doc = dv.nro_doc
                    WHERE dv.doc_orig = 'COBRO' 
                      AND LTRIM(RTRIM(dv.nro_orig)) = LTRIM(RTRIM(@cob_num)) 
                      AND LTRIM(RTRIM(dv.co_tipo_doc)) IN ('IVAN', 'IVAP', 'ISLR', 'N/DB', 'NDEB', 'N/CR', 'AJPA', 'AJNA');

                    DELETE FROM saDocumentoVenta
                    WHERE doc_orig = 'COBRO' 
                      AND LTRIM(RTRIM(nro_orig)) = LTRIM(RTRIM(@cob_num)) 
                      AND LTRIM(RTRIM(co_tipo_doc)) IN ('IVAN', 'IVAP', 'ISLR', 'N/DB', 'NDEB', 'N/CR', 'AJPA', 'AJNA');
                `);

            const autoGeneratedKeys = new Set(
                (resCobroDocs.recordsets[0] || []).map(d => `${d.co_tipo_doc}:${d.nro_doc}`)
            );

            // 7. Actualizar Cabecera de Cobro
            let collectionMone = data.co_mone || 'USD';
            if (collectionMone.trim().toUpperCase() === 'US$') {
                collectionMone = 'USD';
            }
            const rateCobro = Number(data.tasa || 1);

            let totalAbonoBs = 0;
            renglonesInput.forEach((line) => {
                totalAbonoBs += Number(line.mont_cob || 0);
            });

            let totalFormasPagoBs = 0;
            if (data.formas_pago && Array.isArray(data.formas_pago)) {
                data.formas_pago.forEach((fp) => {
                    totalFormasPagoBs += Math.abs(Number(fp.mont_doc || fp.monto || 0));
                });
            }

            let finalMontoHeader = 0;
            if (data.formas_pago && data.formas_pago.length > 0) {
                finalMontoHeader = collectionMone === 'USD' 
                    ? Math.round((totalFormasPagoBs / rateCobro) * 100) / 100 
                    : totalFormasPagoBs;
            } else {
                finalMontoHeader = 0.00;
            }

            const defaultDescrip = isAdvanceUpdate ? 'ANTICIPO CLIENTE' : 'COBRO DE CLIENTE';

            await transaction.request()
                .input('cob_num', sql.Char(20), cobNum)
                .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                .input('co_ven', sql.Char(6), padProfit(data.co_ven || defVen, 6))
                .input('co_mone', sql.Char(6), padProfit(collectionMone, 6))
                .input('tasa', sql.Decimal(21, 8), rateCobro)
                .input('fecha', sql.SmallDateTime, tsDate)
                .input('monto', sql.Decimal(18, 2), finalMontoHeader)
                .input('descrip', sql.VarChar(60), (data.descrip || defaultDescrip).substring(0, 60))
                .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                .query(`
                    UPDATE saCobro
                    SET fecha = @fecha, co_cli = @co_cli, co_ven = @co_ven, co_mone = @co_mone, tasa = @tasa,
                        monto = @monto, descrip = @descrip, co_us_mo = @co_us_mo, fe_us_mo = GETDATE()
                    WHERE cob_num = @cob_num
                `);

            // Mapas y variables para relacionar Renglones
            const rengDocGuidMap = new Map();
            const ivanRengGuidMap = new Map();
            const docMetaMap = new Map();
            const insertedRenglones = [];

            // 8. Re-Insertar Renglones de Documentos (saCobroDocReng)
            const cleanRenglones = isAdvanceUpdate ? [] : renglonesInput.filter(r => {
                const type = r.co_tipo_doc ? r.co_tipo_doc.trim().toUpperCase() : '';
                const num = r.nro_doc ? r.nro_doc.trim() : '';
                const key = `${type}:${num}`;
                return !['IVAN', 'IVAP', 'ISLR'].includes(type) && !autoGeneratedKeys.has(key);
            });
            const parentTypes = ['FACT', 'NDEB', 'N/DB', 'GIRO', 'AJPA', 'AJPM'];
            const creditDocTypes = ['N/CR', 'AJNA', 'AJNM', 'ADEL'];
            const parentLines = cleanRenglones.filter(r => parentTypes.includes(r.co_tipo_doc.trim().toUpperCase()));
            const childLines = cleanRenglones.filter(r => !parentTypes.includes(r.co_tipo_doc.trim().toUpperCase()));

            // 8.0 Actualizar anticipo directo (AJNM/ADEL) si aplica
            if (isAdvanceUpdate && existingAdvanceDocs.length > 0) {
                const advDoc = existingAdvanceDocs[0];
                const advMontoBs = Math.round(totalFormasPagoBs * 100) / 100;
                const advObserva = String(data.descrip || `ANTICIPO CLIENTE COBRO N° ${cob_num}`).trim().substring(0, 120);

                await transaction.request()
                    .input('co_tipo_doc', sql.Char(6), padProfit(advDoc.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(advDoc.nro_doc, 20))
                    .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                    .input('co_ven', sql.Char(6), padProfit(data.co_ven || defVen, 6))
                    .input('co_mone', sql.Char(6), padProfit(collectionMone, 6))
                    .input('tasa', sql.Decimal(21, 8), rateCobro)
                    .input('observa', sql.VarChar(120), advObserva)
                    .input('fec_doc', sql.SmallDateTime, tsDate)
                    .input('monto_bs', sql.Decimal(18, 2), advMontoBs)
                    .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                    .query(`
                        UPDATE saDocumentoVenta
                        SET co_cli = @co_cli,
                            co_ven = @co_ven,
                            co_mone = @co_mone,
                            tasa = @tasa,
                            observa = @observa,
                            fec_reg = @fec_doc,
                            fec_emis = @fec_doc,
                            fec_venc = @fec_doc,
                            total_bruto = @monto_bs,
                            total_neto = @monto_bs,
                            saldo = @monto_bs,
                            co_us_mo = @co_us_mo,
                            co_sucu_mo = @co_sucu_mo,
                            fe_us_mo = GETDATE()
                        WHERE LTRIM(RTRIM(co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                          AND LTRIM(RTRIM(nro_doc)) = LTRIM(RTRIM(@nro_doc))
                    `);

                await transaction.request()
                    .input('reng_num', sql.Int, 1)
                    .input('cob_num', sql.Char(20), cobNum)
                    .input('co_tipo_doc', sql.Char(6), padProfit(advDoc.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(advDoc.nro_doc, 20))
                    .input('mont_cob', sql.Decimal(18, 2), 0.00)
                    .input('co_sucu_in', sql.Char(6), padProfit(cobRecord.co_sucu_in || sucuCode, 6))
                    .input('co_us_in', sql.Char(6), padProfit(cobRecord.co_us_in || auditUser, 6))
                    .input('fe_us_in', sql.SmallDateTime, cobRecord.fe_us_in || tsDate)
                    .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                    .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                    .query(`
                        INSERT INTO saCobroDocReng (
                            reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                            dppago_porc_desc, dppago_monto, monto_retencion_iva, monto_retencion,
                            co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo,
                            trasnfe, revisado, rowguid
                        ) VALUES (
                            @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                            0, 0, 0, 0,
                            @co_sucu_in, @co_us_in, @fe_us_in, @co_sucu_mo, @co_us_mo, GETDATE(),
                            NULL, NULL, NEWID()
                        )
                    `);
            }

            // 2.3 Procesar Retención de Timbre Fiscal 1x1000 (AJNM) para Entes Gubernamentales (PUT)
            if (!isAdvanceUpdate && data.timbre_fiscal && (data.timbre_fiscal.aplicar || Number(data.timbre_fiscal.monto_bs) > 0.01)) {
                const timbreMontoBs = Math.round((Number(data.timbre_fiscal.monto_bs) || 0) * 100) / 100;
                if (timbreMontoBs > 0.01) {
                    const corrAj = await getProximoConsecutivo({
                        runner: transaction,
                        co_tipo_serie: 'V012',
                        co_consecutivos: ['DOC_VEN_AJNM'],
                        co_sucur: sucuCode,
                        table: 'saDocumentoVenta',
                        col: 'nro_doc'
                    });
                    const ajDocNum = corrAj.docNum;
                    const timbreTag = resolveTimbreTag(data.timbre_fiscal);
                    const ajObserva = `RETENCION TIMBRE FISCAL ${timbreTag} COBRO N° ${cob_num}`.substring(0, 120);

                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit('AJNM', 6))
                        .input('nro_doc', sql.Char(20), padProfit(ajDocNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                        .input('co_ven', sql.Char(6), padProfit(data.co_ven || defVen || '01', 6))
                        .input('co_mone', sql.Char(6), padProfit(data.co_mone || 'USD', 6))
                        .input('tasa', sql.Decimal(21, 8), data.tasa || 1.00)
                        .input('observa', sql.VarChar(120), ajObserva)
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 0)
                        .input('nro_orig', sql.VarChar(20), cob_num)
                        .input('total_bruto', sql.Decimal(18, 2), timbreMontoBs)
                        .input('total_neto', sql.Decimal(18, 2), timbreMontoBs)
                        .input('saldo', sql.Decimal(18, 2), timbreMontoBs)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), CONVERT(VARCHAR(10), GETDATE(), 120), 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, @nro_doc, @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0.00, 0.00
                            )
                        `);

                    childLines.push({
                        co_tipo_doc: 'AJNM',
                        nro_doc: ajDocNum,
                        mont_cob: timbreMontoBs,
                        monto_retencion_iva: 0,
                        monto_retencion: 0,
                        parent_doc: parentLines[0]?.nro_doc
                    });

                    console.log(`✨ [COBROS] Retención Timbre Fiscal ${timbreTag} generada como AJNM ${ajDocNum} (${timbreMontoBs} Bs) para cobro ${cob_num} (PUT)`);
                }
            }

            const sortedRenglones = [...parentLines, ...childLines];

            // Calcular monto total de créditos aplicados presentes en los renglones child
            const totalCreditInCobro = childLines.reduce((acc, c) => {
                const cType = c.co_tipo_doc?.trim()?.toUpperCase();
                return creditDocTypes.includes(cType) ? acc + Math.abs(Number(c.mont_cob) || 0) : acc;
            }, 0);

            const cliEligRes = await transaction.request()
                .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                .query(`
                    SELECT TOP 1 RTRIM(co_cli) AS co_cli, RTRIM(ISNULL(rif, '')) AS rif,
                           RTRIM(ISNULL(tipo_per, '')) AS tipo_per, contrib, contribu_e, ISNULL(porc_esp, 0) AS porc_esp
                    FROM saCliente
                    WHERE LTRIM(RTRIM(co_cli)) = LTRIM(RTRIM(@co_cli))
                `);
            const clientRetentionElig = evaluateClientRetentionEligibility(
                cliEligRes.recordset[0] || { co_cli: data.co_cli }
            );

            let nextRengNum = 1;

            for (let i = 0; i < sortedRenglones.length; i++) {
                const line = sortedRenglones[i];
                const rengNum = nextRengNum++;

                let parentGuid = null;
                if (!parentTypes.includes(line.co_tipo_doc.trim().toUpperCase())) {
                    const lookupKey = line.parent_doc ? line.parent_doc.trim() : line.nro_doc?.trim();
                    parentGuid = rengDocGuidMap.get(lookupKey);
                    // Seguridad: si no se encontró por lookupKey pero existen documentos de débito padres registrados en este cobro,
                    // enlazar automáticamente al primer documento padre registrado
                    if (!parentGuid && parentLines.length > 0) {
                        const firstParentKey = parentLines[0].nro_doc ? parentLines[0].nro_doc.trim() : null;
                        if (firstParentKey && rengDocGuidMap.has(firstParentKey)) {
                            parentGuid = rengDocGuidMap.get(firstParentKey);
                        }
                    }
                }

                let docSaldo = 0;
                let docTasa = 1;
                let docMone = 'BS';
                let docCoCli = data.co_cli;
                let docCoVen = data.co_ven || defVen;

                let docFecEmisStr = '';
                let docNControl = '';
                let docOrig = '';
                let docNroOrig = '';
                let docTotalNeto = 0;
                let docMontoImp = 0;
                let docCoSucuIn = '';
                let docImpfisfac = '';
                const docTypeUpper = line.co_tipo_doc.trim().toUpperCase();
                const isNcLine = ['N/CR', 'NCR'].includes(docTypeUpper);
                const queryTypes = ['FACT', 'NDEB', 'N/DB', 'GIRO', 'AJPA', 'AJPM', 'N/CR', 'NCR', 'AJNA', 'AJNM', 'ADEL'];
                if (queryTypes.includes(docTypeUpper)) {
                    const docInfo = await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit(line.co_tipo_doc, 6))
                        .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                        .query(`
                            SELECT RTRIM(dv.co_mone) AS co_mone, dv.tasa, dv.saldo, dv.total_neto, dv.co_cli, dv.co_ven,
                                   ISNULL(dv.monto_imp, 0) AS monto_imp,
                                   RTRIM(ISNULL(dv.co_sucu_in, '')) AS co_sucu_in,
                                   COALESCE(NULLIF(RTRIM(fv.impfisfac), ''), NULLIF(RTRIM(fv.impfis), ''), NULLIF(RTRIM(dv.impfisfac), ''), RTRIM(ISNULL(dv.impfis, ''))) AS impfisfac,
                                   RTRIM(ISNULL(dv.n_control, '')) AS n_control,
                                   RTRIM(ISNULL(dv.doc_orig, '')) AS doc_orig,
                                   RTRIM(ISNULL(dv.nro_orig, '')) AS nro_orig,
                                   CONVERT(VARCHAR(10), dv.fec_emis, 120) AS fec_emis_str
                            FROM saDocumentoVenta dv WITH (UPDLOCK, ROWLOCK)
                            LEFT JOIN saFacturaVenta fv
                                ON LTRIM(RTRIM(dv.co_tipo_doc)) = 'FACT'
                               AND fv.doc_num = dv.nro_doc
                            WHERE LTRIM(RTRIM(dv.co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                              AND LTRIM(RTRIM(dv.nro_doc)) = LTRIM(RTRIM(@nro_doc))
                        `);
                    if (docInfo.recordset.length > 0) {
                        docSaldo = Number(docInfo.recordset[0].saldo || 0);
                        docTotalNeto = Number(docInfo.recordset[0].total_neto || docSaldo);
                        docMontoImp = Number(docInfo.recordset[0].monto_imp || 0);
                        docCoSucuIn = docInfo.recordset[0].co_sucu_in || '';
                        docImpfisfac = docInfo.recordset[0].impfisfac || '';
                        docTasa = Number(docInfo.recordset[0].tasa || 1);
                        docMone = docInfo.recordset[0].co_mone || 'BS';
                        docCoCli = docInfo.recordset[0].co_cli || docCoCli;
                        docCoVen = docInfo.recordset[0].co_ven || docCoVen;
                        docNControl = docInfo.recordset[0].n_control || '';
                        docOrig = docInfo.recordset[0].doc_orig || '';
                        docNroOrig = docInfo.recordset[0].nro_orig || '';
                        docFecEmisStr = docInfo.recordset[0].fec_emis_str || '';
                    }
                }

                let finalMontCob = Math.abs(Number(line.mont_cob || 0));
                let adjustedMontoRetencionIva = Math.abs(Number(line.monto_retencion_iva || 0));
                let adjustedMontoRetencion = Math.abs(Number(line.monto_retencion || 0));
                const hasLineRetention = adjustedMontoRetencionIva > 0.005 || adjustedMontoRetencion > 0.005;

                // Validación estricta de elegibilidad fiscal del cliente y del documento en edición
                if (adjustedMontoRetencionIva > 0.005) {
                    if (clientRetentionElig.isPersonaNatural) {
                        throw new Error('El cliente es Persona Natural; no aplican retenciones de IVA.');
                    }
                    if (!clientRetentionElig.canRetainIva) {
                        throw new Error('El cliente no es Contribuyente Especial con porcentaje de retención activo; no aplica retención de IVA.');
                    }
                    if (!['FACT', 'N/DB', 'NDEB', 'N/CR', 'NCR'].includes(docTypeUpper)) {
                        throw new Error(`El tipo de documento ${docTypeUpper} no admite retención de IVA.`);
                    }
                    if (!isNcLine) {
                        const isDebitFiscal = isFiscalDebitDocRow({
                            coSucuIn: docCoSucuIn,
                            montoImp: docMontoImp,
                            impfisfac: docImpfisfac,
                            defaultFiscalSucu: sucuCode
                        });
                        if (!isDebitFiscal) {
                            throw new Error(`No se puede registrar retención de IVA en el documento ${line.nro_doc.trim()} porque no es un documento fiscal.`);
                        }
                    }
                    if (!(docMontoImp > 0)) {
                        throw new Error(`No se puede registrar retención de IVA en el documento ${line.nro_doc.trim()} porque no posee IVA gravado.`);
                    }
                }

                if (adjustedMontoRetencion > 0.005) {
                    if (clientRetentionElig.isPersonaNatural) {
                        throw new Error('El cliente es Persona Natural; no aplica retención de ISLR.');
                    }
                    if (!['FACT', 'N/DB', 'NDEB'].includes(docTypeUpper)) {
                        throw new Error(`El tipo de documento ${docTypeUpper} no admite retención de ISLR.`);
                    }
                    const isDebitFiscal = isFiscalDebitDocRow({
                        coSucuIn: docCoSucuIn,
                        montoImp: docMontoImp,
                        impfisfac: docImpfisfac,
                        defaultFiscalSucu: sucuCode
                    });
                    if (!isDebitFiscal) {
                        throw new Error(`No se puede registrar retención de ISLR en el documento ${line.nro_doc.trim()} porque no es un documento fiscal.`);
                    }
                }

                // Respaldo de seguridad: si es un documento de crédito (N/CR, AJNA, AJNM, ADEL) y vino con mont_cob = 0 pero tiene saldo
                if (creditDocTypes.includes(docTypeUpper) && finalMontCob <= 0.005) {
                    if (hasLineRetention) {
                        finalMontCob = 0;
                    } else if (docSaldo > 0 && childLines.length === 1 && parentLines.length === 0) {
                        finalMontCob = docSaldo;
                    } else {
                        // Si no se asignó monto ni retención en este cobro, omitir para no amortizar indebidamente
                        continue;
                    }
                }

                let diffBs = 0;

                let totalRebaje = finalMontCob + adjustedMontoRetencionIva + adjustedMontoRetencion;
                const isExclusiveNcRetention = isNcLine && hasLineRetention && finalMontCob <= 0.005;
                if (queryTypes.includes(docTypeUpper) && !isExclusiveNcRetention && docSaldo <= 0.01 && totalRebaje > 0.01) {
                    throw new Error(`El documento ${docTypeUpper} ${line.nro_doc.trim()} ya fue cobrado en su totalidad (saldo Bs. 0,00). Recargue la pantalla para actualizar los documentos pendientes.`);
                }

                const isFactura = docTypeUpper === 'FACT';
                const isPreviousDateDoc = docFecEmisStr && docFecEmisStr < cobroFechaStr;

                // Diferencial Cambiario SOLO para facturas de venta (FACT) cuando esté habilitado
                if (generarDiferencial && isFactura && isPreviousDateDoc && docSaldo > 0 && docTasa > 0 && rateCobro > docTasa) {
                    const saldoUsd = docSaldo / docTasa;
                    const montoBsActual = Math.round((saldoUsd * rateCobro) * 100) / 100;
                    diffBs = Math.max(0, Math.round((montoBsActual - docSaldo) * 100) / 100);

                    // La factura original se amortiza exactamente por su saldo en Bs original
                    finalMontCob = Math.max(0, docSaldo - adjustedMontoRetencionIva - adjustedMontoRetencion);
                    totalRebaje = finalMontCob + adjustedMontoRetencionIva + adjustedMontoRetencion;
                } else {
                    if (totalRebaje > docSaldo) {
                        const excess = totalRebaje - docSaldo;
                        const maxOverpayTolerance = Math.max(25.0, (rateCobro > 0 ? rateCobro : docTasa) * 0.05);
                        if (excess > maxOverpayTolerance) {
                            throw new Error(`El monto aplicado a ${docTypeUpper} ${line.nro_doc.trim()} excede su saldo pendiente actual (saldo Bs. ${docSaldo.toFixed(2)}). Recargue la pantalla para actualizar los documentos pendientes.`);
                        }
                        finalMontCob = Math.max(0, finalMontCob - excess);
                        totalRebaje = finalMontCob + adjustedMontoRetencionIva + adjustedMontoRetencion;
                    } else if (!creditDocTypes.includes(docTypeUpper) && docSaldo > 0 && (docSaldo - totalRebaje) > 0) {
                        // Tolerancia contable de redondeo al saldar en divisa o bolívares
                        const diffPendingBs = docSaldo - totalRebaje;
                        const diffPendingUsd = rateCobro > 0 ? (diffPendingBs / rateCobro) : 0;
                        const maxBsTolerance = Math.max(25.0, (rateCobro > 0 ? rateCobro : docTasa) * 0.02);
                        if (
                            diffPendingUsd <= 0.02 ||
                            diffPendingBs <= maxBsTolerance ||
                            (parentLines.length === 1 && totalCreditInCobro > 0 && Math.abs(diffPendingBs - totalCreditInCobro) <= maxBsTolerance)
                        ) {
                            finalMontCob = Math.max(0, docSaldo - adjustedMontoRetencionIva - adjustedMontoRetencion);
                            totalRebaje = docSaldo;
                        }
                    } else if (creditDocTypes.includes(docTypeUpper) && finalMontCob > 0.005 && docSaldo > 0 && (docSaldo - totalRebaje) > 0 && (docSaldo - totalRebaje) <= 0.05) {
                        finalMontCob = Math.max(0, docSaldo - adjustedMontoRetencionIva - adjustedMontoRetencion);
                        totalRebaje = docSaldo;
                    }
                }

                const guidResult = await transaction.request().query('SELECT NEWID() AS guid');
                const lineGuid = guidResult.recordset[0].guid;
                rengDocGuidMap.set(line.nro_doc?.trim(), lineGuid);
                docMetaMap.set(line.nro_doc?.trim(), {
                    co_tipo_doc: docTypeUpper,
                    isNcLine,
                    docNControl,
                    docOrig,
                    docNroOrig,
                    docTotalNeto,
                    docFecEmisStr
                });

                const lineTipoOrigen = (generarDiferencial && isFactura && Math.abs(diffBs) > 0.01) ? 2 : null;

                await transaction.request()
                    .input('reng_num', sql.Int, rengNum)
                    .input('cob_num', sql.Char(20), cobNum)
                    .input('co_tipo_doc', sql.Char(6), padProfit(line.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                    .input('mont_cob', sql.Decimal(18, 2), totalRebaje)
                    .input('monto_retencion_iva', sql.Decimal(18, 5), adjustedMontoRetencionIva)
                    .input('monto_retencion', sql.Decimal(18, 2), adjustedMontoRetencion)
                    .input('rowguid_reng_ori', sql.UniqueIdentifier, parentGuid)
                    .input('tipo_origen', sql.Int, lineTipoOrigen)
                    .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                    .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                    .input('rowguid', sql.UniqueIdentifier, lineGuid)
                    .query(`
                        INSERT INTO saCobroDocReng (
                            reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                            dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                            reten_tercero_rowguid_ori, tipo_doc, num_doc, rowguid_reng_ori,
                            tipo_origen, gen_origen, co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo,
                            trasnfe, revisado, rowguid
                        ) VALUES (
                            @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                            0.00, 0.00, @monto_retencion_iva, @monto_retencion,
                            NULL, NULL, NULL, @rowguid_reng_ori,
                            @tipo_origen, NULL, @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(),
                            NULL, NULL, @rowguid
                        )
                    `);

                // Rebajar saldo en saDocumentoVenta
                totalRebaje = finalMontCob + adjustedMontoRetencionIva + adjustedMontoRetencion;
                const saldoZeroThreshold = creditDocTypes.includes(docTypeUpper) ? 0.05 : 2.00;
                await transaction.request()
                    .input('co_tipo_doc', sql.Char(6), padProfit(line.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                    .input('rebaje', sql.Decimal(18, 2), totalRebaje)
                    .input('zero_thresh', sql.Decimal(18, 2), saldoZeroThreshold)
                    .input('user', sql.Char(6), padProfit(auditUser, 6))
                    .query(`
                        UPDATE saDocumentoVenta
                        SET saldo = CASE WHEN (saldo - @rebaje) <= @zero_thresh OR (@zero_thresh >= 2.00 AND (saldo - @rebaje) <= (@rebaje * 0.001)) THEN 0.00 ELSE saldo - @rebaje END,
                            fe_us_mo = GETDATE(),
                            co_us_mo = @user
                        WHERE LTRIM(RTRIM(co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                          AND LTRIM(RTRIM(nro_doc)) = LTRIM(RTRIM(@nro_doc))
                    `);

                if (line.co_tipo_doc.trim().toUpperCase() === 'FACT') {
                    await transaction.request()
                        .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                        .input('rebaje', sql.Decimal(18, 2), totalRebaje)
                        .input('user', sql.Char(6), padProfit(auditUser, 6))
                        .query(`
                            UPDATE saFacturaVenta
                            SET saldo = CASE WHEN (saldo - @rebaje) <= 2.00 OR (saldo - @rebaje) <= (@rebaje * 0.001) THEN 0.00 ELSE saldo - @rebaje END,
                                fe_us_mo = GETDATE(),
                                co_us_mo = @user
                            WHERE LTRIM(RTRIM(doc_num)) = LTRIM(RTRIM(@nro_doc))
                        `);
                }

                // Generar documentos retención de IVA (IVAN para débito / IVAP para N/CR con origen fiscal)
                if (adjustedMontoRetencionIva > 0) {
                    const retIvaMatch = data.retenciones_iva?.find(r => r.nro_doc_asoc?.trim() === line.nro_doc?.trim());
                    const numComprobante = (retIvaMatch?.num_comprobante || '').trim();

                    if (!numComprobante) {
                        throw new Error(`Debe especificar el número de comprobante de retención de IVA para el documento ${line.nro_doc.trim()}.`);
                    }

                    if (isNcLine) {
                        const origCheck = await resolveNcrOriginDoc(transaction, {
                            nroDoc: line.nro_doc,
                            docOrig,
                            nroOrig: docNroOrig,
                            defaultFiscalSucu: sucuCode
                        });
                        const providedAffected = (retIvaMatch?.numero_documento_afectado || '').trim();
                        const validProvidedAffected = (providedAffected && providedAffected !== '0' && providedAffected !== line.nro_doc.trim())
                            ? providedAffected
                            : '';
                        const ncrOriginDocNum = origCheck.numDocOrig || validProvidedAffected;

                        if (!ncrOriginDocNum) {
                            throw new Error(`No se puede guardar retención de IVA en la Nota de Crédito ${line.nro_doc.trim()} porque no posee un documento de origen fiscal asociado.`);
                        }
                        if (origCheck.row && !origCheck.isFiscal) {
                            throw new Error(`No se puede guardar retención de IVA en la Nota de Crédito ${line.nro_doc.trim()} porque su documento de origen (${ncrOriginDocNum}) no es fiscal.`);
                        }
                        const meta = docMetaMap.get(line.nro_doc?.trim());
                        if (meta) meta.ncrOriginDocNum = ncrOriginDocNum;
                    }

                    const { retDocType, retDocNum: ivanNum } = await resolveIvaRetentionDocInfo(transaction, {
                        isNcLine,
                        sucuCode
                    });

                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit(retDocType, 6))
                        .input('nro_doc', sql.Char(20), padProfit(ivanNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                        .input('co_ven', sql.Char(6), padProfit(data.co_ven || defVen, 6))
                        .input('co_mone', sql.Char(6), padProfit(docMone, 6))
                        .input('tasa', sql.Decimal(21, 8), docTasa)
                        .input('observa', sql.VarChar(120), `COBRO N° ${cob_num}`)
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 0)
                        .input('nro_orig', sql.VarChar(20), cob_num)
                        .input('total_bruto', sql.Decimal(18, 2), adjustedMontoRetencionIva)
                        .input('total_neto', sql.Decimal(18, 2), adjustedMontoRetencionIva)
                        .input('saldo', sql.Decimal(18, 2), 0.00)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('num_comprobante', sql.Char(14), numComprobante.substring(0, 14))
                        .input('fecha_doc', sql.SmallDateTime, originalCobDate)
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca, num_comprobante, tipo_imp
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                CONVERT(VARCHAR(10), @fecha_doc, 120), CONVERT(VARCHAR(10), @fecha_doc, 120), CONVERT(VARCHAR(10), @fecha_doc, 120), 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, '', @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0, 0, @num_comprobante, 7
                            )
                        `);

                    // Insertar renglón de IVAN / IVAP en saCobroDocReng
                    const ivanRengNum = nextRengNum++;
                    const ivanRengGuidResult = await transaction.request().query('SELECT NEWID() AS guid');
                    const ivanRengGuid = ivanRengGuidResult.recordset[0].guid;
                    ivanRengGuidMap.set(line.nro_doc?.trim(), ivanRengGuid);

                    await transaction.request()
                        .input('reng_num', sql.Int, ivanRengNum)
                        .input('cob_num', cobNum)
                        .input('co_tipo_doc', sql.Char(6), padProfit(retDocType, 6))
                        .input('nro_doc', sql.Char(20), padProfit(ivanNum, 20))
                        .input('mont_cob', sql.Decimal(18, 2), adjustedMontoRetencionIva)
                        .input('rowguid_reng_ori', sql.UniqueIdentifier, lineGuid)
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('rowguid', sql.UniqueIdentifier, ivanRengGuid)
                        .query(`
                            INSERT INTO saCobroDocReng (
                                reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                                dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                                rowguid_reng_ori, co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                                0.00, 0.00, 0.00, 0.00,
                                @rowguid_reng_ori, @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(), @rowguid
                            )
                        `);
                }

                // Generar documentos retención de ISLR
                if (adjustedMontoRetencion > 0) {
                    let islrNum = null;
                    try {
                        const islrRes = await transaction.request()
                            .input('sCo_Sucur', sql.Char(6), padProfit(sucuCode, 6))
                            .input('sCo_Consecutivo', sql.Char(16), padProfit('DOC_VEN_ISLR', 16))
                            .execute('pConsecutivoProximo');
                        islrNum = islrRes.recordset[0]?.ProximoConsecutivo?.trim();
                    } catch (err) {
                        const islrResGlobal = await transaction.request()
                            .input('sCo_Sucur', sql.Char(6), '')
                            .input('sCo_Consecutivo', sql.Char(16), padProfit('DOC_VEN_ISLR', 16))
                            .execute('pConsecutivoProximo');
                        islrNum = islrResGlobal.recordset[0]?.ProximoConsecutivo?.trim();
                    }

                    if (!islrNum) {
                        throw new Error('No se pudo obtener el próximo consecutivo para el documento ISLR.');
                    }

                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit('ISLR', 6))
                        .input('nro_doc', sql.Char(20), padProfit(islrNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                        .input('co_ven', sql.Char(6), padProfit(data.co_ven || defVen, 6))
                        .input('co_mone', sql.Char(6), padProfit(docMone, 6))
                        .input('tasa', sql.Decimal(21, 8), docTasa)
                        .input('observa', sql.VarChar(120), `COBRO N° ${cob_num}`)
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 0)
                        .input('nro_orig', sql.VarChar(20), cob_num)
                        .input('total_bruto', sql.Decimal(18, 2), adjustedMontoRetencion)
                        .input('total_neto', sql.Decimal(18, 2), adjustedMontoRetencion)
                        .input('saldo', sql.Decimal(18, 2), 0.00)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('fecha_doc', sql.SmallDateTime, originalCobDate)
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                CONVERT(VARCHAR(10), @fecha_doc, 120), CONVERT(VARCHAR(10), @fecha_doc, 120), CONVERT(VARCHAR(10), @fecha_doc, 120), 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, '', @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0, 0
                            )
                        `);

                    // Insertar renglón de ISLR en saCobroDocReng
                    const islrRengNum = nextRengNum++;
                    const islrRengGuidResult = await transaction.request().query('SELECT NEWID() AS guid');
                    const islrRengGuid = islrRengGuidResult.recordset[0].guid;

                    await transaction.request()
                        .input('reng_num', sql.Int, islrRengNum)
                        .input('cob_num', cobNum)
                        .input('co_tipo_doc', sql.Char(6), padProfit('ISLR', 6))
                        .input('nro_doc', sql.Char(20), padProfit(islrNum, 20))
                        .input('mont_cob', sql.Decimal(18, 2), adjustedMontoRetencion)
                        .input('rowguid_reng_ori', sql.UniqueIdentifier, lineGuid)
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('rowguid', sql.UniqueIdentifier, islrRengGuid)
                        .query(`
                            INSERT INTO saCobroDocReng (
                                reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                                dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                                rowguid_reng_ori, co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                                0.00, 0.00, 0.00, 0.00,
                                @rowguid_reng_ori, @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(), @rowguid
                            )
                        `);
                }

                insertedRenglones.push({
                    co_tipo_doc: line.co_tipo_doc,
                    nro_doc: line.nro_doc,
                    rowguid: lineGuid
                });

                // Generar Ajuste Positivo Automático (AJPA) o Negativo Automático (AJNA) por diferencial cambiario en edición (SOLO facturas)
                if (generarDiferencial && isFactura && Math.abs(diffBs) > 0.01) {
                    const isDebit = diffBs > 0;
                    const diffDocType = isDebit ? 'AJPA' : 'AJNA';
                    const consecName = isDebit ? 'DOC_VEN_AJPA' : 'DOC_VEN_AJNA';
                    const tipoSerieDiff = isDebit ? 'V013' : 'V011';

                    const corrDiff = await getProximoConsecutivo({
                        runner: transaction,
                        co_tipo_serie: tipoSerieDiff,
                        co_consecutivos: [consecName],
                        co_sucur: sucuCode,
                        table: 'saDocumentoVenta',
                        col: 'nro_doc',
                        filter_col: 'co_tipo_doc',
                        filter_val: diffDocType
                    });
                    const diffDocNum = corrDiff.docNum;

                    // Insertar AJPA o AJNA en saDocumentoVenta
                    await transaction.request()
                        .input('co_tipo_doc', sql.Char(6), padProfit(diffDocType, 6))
                        .input('nro_doc', sql.Char(20), padProfit(diffDocNum, 20))
                        .input('co_cli', sql.Char(16), padProfit(docCoCli, 16))
                        .input('co_ven', sql.Char(6), padProfit(docCoVen, 6))
                        .input('co_mone', sql.Char(6), padProfit('BS', 6))
                        .input('tasa', sql.Decimal(21, 8), 1.00)
                        .input('observa', sql.VarChar(120), (`Diferencial Cambiario COBRO N° ${cob_num} ${line.nro_doc.trim()}`).substring(0, 120))
                        .input('doc_orig', sql.Char(6), padProfit('COBRO', 6))
                        .input('tipo_origen', sql.Int, 2)
                        .input('nro_orig', sql.VarChar(20), cob_num)
                        .input('total_bruto', sql.Decimal(18, 2), Math.abs(diffBs))
                        .input('total_neto', sql.Decimal(18, 2), Math.abs(diffBs))
                        .input('saldo', sql.Decimal(18, 2), 0.00)
                        .input('fecha_cobro', sql.VarChar(10), cobroFechaStr)
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saDocumentoVenta (
                                co_tipo_doc, nro_doc, co_cli, co_ven, co_mone, tasa, observa,
                                fec_reg, fec_emis, fec_venc, anulado, aut, contrib,
                                doc_orig, tipo_origen, nro_orig, saldo, total_bruto,
                                total_neto, monto_imp, monto_imp2, monto_imp3, porc_imp, porc_imp2, porc_imp3,
                                comis1, comis2, comis3, comis4, comis5, comis6, adicional, ven_ter,
                                otros1, otros2, otros3, n_control, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid,
                                monto_desc_glob, monto_reca, tipo_imp
                            ) VALUES (
                                @co_tipo_doc, @nro_doc, @co_cli, @co_ven, @co_mone, @tasa, @observa,
                                @fecha_cobro, @fecha_cobro, @fecha_cobro, 0, 1, 0,
                                @doc_orig, @tipo_origen, @nro_orig, @saldo, @total_bruto,
                                @total_neto, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, 0, 0, 0, 0, 0,
                                0, 0, 0, NULL, @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID(),
                                0.00, 0.00, '7'
                            )
                        `);

                    // Insertar renglón en saCobroDocReng enlazado al renglón de la factura mediante rowguid_reng_ori y tipo_origen = 2
                    const diffRengNum = nextRengNum++;
                    const diffRengGuidResult = await transaction.request().query('SELECT NEWID() AS guid');
                    const diffRengGuid = diffRengGuidResult.recordset[0].guid;

                    await transaction.request()
                        .input('reng_num', sql.Int, diffRengNum)
                        .input('cob_num', cobNum)
                        .input('co_tipo_doc', sql.Char(6), padProfit(diffDocType, 6))
                        .input('nro_doc', sql.Char(20), padProfit(diffDocNum, 20))
                        .input('mont_cob', sql.Decimal(18, 2), Math.abs(diffBs))
                        .input('rowguid_reng_ori', sql.UniqueIdentifier, lineGuid)
                        .input('tipo_origen', sql.Int, 2)
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('rowguid', sql.UniqueIdentifier, diffRengGuid)
                        .query(`
                            INSERT INTO saCobroDocReng (
                                reng_num, cob_num, co_tipo_doc, nro_doc, mont_cob,
                                dpcobro_porc_desc, dpcobro_monto, monto_retencion_iva, monto_retencion,
                                rowguid_reng_ori, tipo_origen,
                                co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @cob_num, @co_tipo_doc, @nro_doc, @mont_cob,
                                0.00, 0.00, 0.00, 0.00,
                                @rowguid_reng_ori, @tipo_origen,
                                @co_sucu_in, @co_us_in, GETDATE(), @co_sucu_in, @co_us_in, GETDATE(), @rowguid
                            )
                        `);
                }
            }

            // 9. Re-Insertar Formas de Pago (saCobroTPReng) y crear movimientos en Caja/Banco
            const dummyCaja = '02';
            const validFormasPago = (data.formas_pago || []).filter(tp => Number(tp.mont_doc || 0) > 0);
            const activeFormasPago = validFormasPago.length > 0
                ? validFormasPago
                : [{
                    forma_pag: 'EF',
                    cod_caja: dummyCaja,
                    cod_cta: null,
                    co_ban: null,
                    co_tar: null,
                    num_doc: null,
                    mont_doc: 0,
                    fecha_che: null
                  }];

            for (let i = 0; i < activeFormasPago.length; i++) {
                const tp = activeFormasPago[i];
                const rengNum = i + 1;
                let movNumC = null;
                let movNumB = null;
                const tpFechaChe = parseLocalNoonDate(tp.fecha_che, tsDate);
                const safeDocNum = String(tp.num_doc || '').trim().substring(0, 20);
                const isBankForma = tp.forma_pag === 'TE' || tp.forma_pag === 'DP' || tp.forma_pag === 'CH' || tp.forma_pag === 'TP';

                if (tp.forma_pag === 'EF' || tp.forma_pag === 'TJ' || tp.forma_pag === 'CT') {
                    let isUSDcaja = false;
                    const resCajaInfo = await transaction.request()
                        .input('codCaja', sql.Char(6), padProfit(tp.cod_caja, 6))
                        .query('SELECT RTRIM(co_mone) AS co_mone FROM saCaja WHERE cod_caja = @codCaja');
                    if (resCajaInfo.recordset[0] && resCajaInfo.recordset[0].co_mone !== 'BS' && resCajaInfo.recordset[0].co_mone !== 'VES') {
                        isUSDcaja = true;
                    }

                    const rate = Number(data.tasa || 1);
                    const rawMonto = Number(tp.mont_doc);
                    const finalMontoCaja = isUSDcaja ? Math.round((rawMonto / rate) * 100) / 100 : rawMonto;

                    if (finalMontoCaja > 0) {
                        const corrCaja = await getProximoConsecutivo({
                            runner: transaction,
                            co_tipo_serie: 'B001',
                            co_consecutivos: ['MOVC_NUM', 'B001'],
                            co_sucur: sucuCode,
                            table: 'saMovimientoCaja',
                            col: 'mov_num'
                        });
                        movNumC = corrCaja.docNum;

                        const rMovC = new sql.Request(transaction);
                        rMovC.input('sMov_Num', sql.Char(20), padProfit(movNumC, 20));
                        rMovC.input('sdFecha', sql.SmallDateTime, tsDate);
                        rMovC.input('sDescrip', sql.VarChar(60), (`${isAdvanceUpdate ? 'ANTICIPO' : 'INGR. COBRO'} ${cob_num} - ${data.co_cli}`).substring(0, 60));
                        rMovC.input('sCod_Caja', sql.Char(6), padProfit(tp.cod_caja, 6));
                        rMovC.input('deTasa', sql.Decimal(21, 8), isUSDcaja ? rate : 1);
                        rMovC.input('sTipo_Mov', sql.Char(2), 'I');
                        rMovC.input('sForma_Pag', sql.Char(2), tp.forma_pag);
                        rMovC.input('sNum_Pago', sql.VarChar(20), safeDocNum || null);
                        rMovC.input('sCo_Ban', sql.Char(6), tp.co_ban ? padProfit(tp.co_ban, 6) : null);
                        rMovC.input('sCo_Tar', sql.Char(6), tp.co_tar ? padProfit(tp.co_tar, 6) : null);
                        rMovC.input('sCo_Cta_Ingr_Egr', sql.Char(20), padProfit(defCtaIE, 20));
                        rMovC.input('deMonto', sql.Decimal(18, 2), finalMontoCaja);
                        rMovC.input('bSaldo_Ini', sql.Bit, 0);
                        rMovC.input('sOrigen', sql.Char(3), 'COB');
                        rMovC.input('sDoc_Num', sql.VarChar(20), cob_num.substring(0, 20));
                        rMovC.input('sDep_Num', sql.VarChar(20), null);
                        rMovC.input('bAnulado', sql.Bit, 0);
                        rMovC.input('bDepositado', sql.Bit, 0);
                        rMovC.input('bConciliado', sql.Bit, 0);
                        rMovC.input('bTransferido', sql.Bit, 0);
                        rMovC.input('sdFecha_Che', sql.SmallDateTime, tsDate);
                        rMovC.input('sCo_Us_In', sql.Char(6), padProfit(auditUser, 6));
                        rMovC.input('sCo_Sucu_In', sql.Char(6), padProfit(sucuCode, 6));
                        rMovC.input('sRevisado', sql.Char(1), null);
                        rMovC.input('sTrasnfe', sql.Char(1), null);

                        await rMovC.execute('pInsertarMovimientoCaja');
                        movsCaja.push({
                            mov_num: movNumC,
                            cod_caja: String(tp.cod_caja || '').trim(),
                            forma_pag: tp.forma_pag,
                            monto: finalMontoCaja
                        });
                    }

                } else if (isBankForma) {
                    let isUSDcuenta = false;
                    const resCtaInfo = await transaction.request()
                        .input('codCta', sql.Char(6), padProfit(tp.cod_cta, 6))
                        .query('SELECT RTRIM(co_mone) AS co_mone FROM saCuentaBancaria WHERE cod_cta = @codCta');
                    if (resCtaInfo.recordset[0] && resCtaInfo.recordset[0].co_mone !== 'BS' && resCtaInfo.recordset[0].co_mone !== 'VES') {
                        isUSDcuenta = true;
                    }

                    const rate = Number(data.tasa || 1);
                    const rawMonto = Number(tp.mont_doc);
                    const finalMontoBanco = isUSDcuenta ? Math.round((rawMonto / rate) * 100) / 100 : rawMonto;

                    if (finalMontoBanco > 0) {
                        const corrBanco = await getProximoConsecutivo({
                            runner: transaction,
                            co_tipo_serie: 'B002',
                            co_consecutivos: ['MOVB_NUM', 'B002'],
                            co_sucur: sucuCode,
                            table: 'saMovimientoBanco',
                            col: 'mov_num'
                        });
                        movNumB = corrBanco.docNum;

                        let tipoOp = 'TP';
                        if (tp.forma_pag === 'DP') tipoOp = 'DP';
                        if (tp.forma_pag === 'CH') tipoOp = 'CH';

                        const rMovB = new sql.Request(transaction);
                        rMovB.input('sMov_Num', sql.Char(20), padProfit(movNumB, 20));
                        rMovB.input('sDescrip', sql.VarChar(160), (`${isAdvanceUpdate ? 'ANTICIPO' : 'INGR. COBRO'} ${cob_num} - ${data.co_cli}`).substring(0, 160));
                        rMovB.input('sCod_Cta', sql.Char(6), padProfit(tp.cod_cta, 6));
                        rMovB.input('sdFecha', sql.SmallDateTime, tpFechaChe);
                        rMovB.input('deTasa', sql.Decimal(21, 8), isUSDcuenta ? rate : 1);
                        rMovB.input('sTipo_Op', sql.Char(2), tipoOp);
                        rMovB.input('sDoc_Num', sql.VarChar(20), safeDocNum);
                        rMovB.input('deMonto', sql.Decimal(18, 2), finalMontoBanco);
                        rMovB.input('sCo_Cta_Ingr_Egr', sql.Char(20), padProfit(defCtaIE, 20));
                        rMovB.input('sOrigen', sql.Char(3), 'COB');
                        rMovB.input('sCob_Pag', sql.Char(20), cobNum);
                        rMovB.input('deIDB', sql.Decimal(18, 2), 0.00);
                        rMovB.input('sDep_Num', sql.Char(20), null);
                        rMovB.input('bAnulado', sql.Bit, 0);
                        rMovB.input('bSaldo_Ini', sql.Bit, 0);
                        rMovB.input('bConciliado', sql.Bit, 0);
                        rMovB.input('bOri_Dep', sql.Bit, 0);
                        rMovB.input('iDep_Con', sql.Int, 0);
                        rMovB.input('sCod_IngBen', sql.Char(6), null);
                        rMovB.input('sdFecha_Che', sql.SmallDateTime, tpFechaChe);
                        rMovB.input('sCo_Us_In', sql.Char(6), padProfit(auditUser, 6));
                        rMovB.input('sCo_Sucu_In', sql.Char(6), padProfit(sucuCode, 6));
                        rMovB.input('sRevisado', sql.Char(1), null);
                        rMovB.input('sTrasnfe', sql.Char(1), null);

                        await rMovB.execute('pInsertarMovimientoBanco');
                        const cleanCta = String(tp.cod_cta || '').trim();
                        if (cleanCta) {
                            touchedBankAccounts.add(cleanCta);
                        }
                        movsBanco.push({
                            mov_num: movNumB,
                            cod_cta: cleanCta,
                            tipo_op: tipoOp,
                            monto: finalMontoBanco
                        });
                    }
                }

                await transaction.request()
                    .input('reng_num', sql.Int, rengNum)
                    .input('cob_num', cobNum)
                    .input('co_tar', sql.Char(6), tp.co_tar ? padProfit(tp.co_tar, 6) : null)
                    .input('co_ban', sql.Char(6), tp.co_ban ? padProfit(tp.co_ban, 6) : null)
                    .input('forma_pag', sql.Char(2), tp.forma_pag === 'TE' ? 'TP' : tp.forma_pag)
                    .input('cod_cta', sql.Char(6), tp.cod_cta ? padProfit(tp.cod_cta, 6) : null)
                    .input('cod_caja', sql.Char(6), tp.cod_caja ? padProfit(tp.cod_caja, 6) : null)
                    .input('mov_num_c', sql.Char(20), movNumC ? padProfit(movNumC, 20) : null)
                    .input('mov_num_b', sql.Char(20), movNumB ? padProfit(movNumB, 20) : null)
                    .input('num_doc', sql.Char(20), isBankForma ? padProfit(safeDocNum, 20) : (safeDocNum ? padProfit(safeDocNum, 20) : null))
                    .input('mont_doc', sql.Decimal(18, 2), Number(tp.mont_doc))
                    .input('fecha_che', sql.SmallDateTime, tpFechaChe)
                    .input('co_sucu_in', sql.Char(6), padProfit(cobRecord.co_sucu_in || sucuCode, 6))
                    .input('co_us_in', sql.Char(6), padProfit(cobRecord.co_us_in || auditUser, 6))
                    .input('fe_us_in', sql.SmallDateTime, cobRecord.fe_us_in || tsDate)
                    .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                    .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                    .query(`
                        INSERT INTO saCobroTPReng (
                            reng_num, cob_num, co_tar, co_ban, forma_pag, cod_cta, cod_caja, co_vale,
                            mov_num_c, mov_num_b, num_doc, devuelto, mont_doc, fecha_che,
                            co_sucu_in, co_us_in, fe_us_in, co_sucu_mo, co_us_mo, fe_us_mo,
                            trasnfe, revisado, rowguid
                        ) VALUES (
                            @reng_num, @cob_num, @co_tar, @co_ban, @forma_pag, @cod_cta, @cod_caja, NULL,
                            @mov_num_c, @mov_num_b, @num_doc, 0, @mont_doc, @fecha_che,
                            @co_sucu_in, @co_us_in, @fe_us_in, @co_sucu_mo, @co_us_mo, GETDATE(),
                            NULL, NULL, NEWID()
                        )
                    `);
            }

            // 9. Re-Insertar desgloses de Retenciones de IVA (saCobroRetenIvaReng)
            if (data.retenciones_iva && data.retenciones_iva.length > 0) {
                for (let i = 0; i < data.retenciones_iva.length; i++) {
                    const ret = data.retenciones_iva[i];
                    const parentDocNum = ret.nro_doc_asoc?.trim();
                    const lineGuid = rengDocGuidMap.get(parentDocNum);
                    const targetRengGuid = ivanRengGuidMap.get(parentDocNum) || lineGuid;
                    const meta = docMetaMap.get(parentDocNum);

                    if (!targetRengGuid) continue;

                    let clientRif = ret.rif_contribuyente || '';
                    if (!clientRif) {
                        const cliR = await transaction.request()
                            .input('co_cli', sql.Char(16), padProfit(data.co_cli, 16))
                            .query('SELECT TOP 1 RTRIM(rif) AS rif FROM saCliente WHERE RTRIM(co_cli) = RTRIM(@co_cli)');
                        clientRif = cliR.recordset[0]?.rif || '';
                    }
                    const cleanRif = clientRif.replace(/[^A-Za-z0-9]/g, '').substring(0, 10);
                    const companyRif = (srv.rif || ret.rif_comprador || 'J000000000').replace(/[^A-Za-z0-9]/g, '').substring(0, 10);
                    const alicuota = Number(ret.alicuota || 16);
                    const baseImp = Number(ret.base_imponible || 0);
                    const isNcMeta = Boolean(meta?.isNcLine || ['N/CR', 'NCR'].includes((ret.tipo_documento || '').trim().toUpperCase()));
                    const tipoDocSeniat = isNcMeta
                        ? 'N/CR'
                        : ((ret.tipo_documento || meta?.co_tipo_doc || 'FACT').trim().substring(0, 4));
                    const docAfectadoSeniat = isNcMeta
                        ? (meta?.ncrOriginDocNum || ((ret.numero_documento_afectado && ret.numero_documento_afectado.trim() !== parentDocNum) ? ret.numero_documento_afectado.trim() : '0'))
                        : ((ret.numero_documento_afectado && ret.numero_documento_afectado.trim() !== parentDocNum) ? ret.numero_documento_afectado.trim() : '0');
                    const docControlSeniat = ret.numero_control_documento || meta?.docNControl || parentDocNum;
                    const docDateVal = ret.fecha_documento
                        ? new Date(ret.fecha_documento)
                        : (meta?.docFecEmisStr ? new Date(meta.docFecEmisStr) : originalCobDate);

                    await transaction.request()
                        .input('reng_num', sql.Int, 1)
                        .input('rowguid_reng_cob', sql.UniqueIdentifier, targetRengGuid)
                        .input('rif_contribuyente', sql.Char(10), padProfit(cleanRif, 10))
                        .input('periodo_impositivo', sql.Decimal(6, 0), Number(ret.periodo_impositivo || 0))
                        .input('fecha_documento', sql.SmallDateTime, docDateVal)
                        .input('tipo_operacion', sql.Char(1), 'C')
                        .input('tipo_documento', sql.Char(4), padProfit(tipoDocSeniat, 4))
                        .input('rif_comprador', sql.Char(10), padProfit(companyRif, 10))
                        .input('numero_documento', sql.Char(20), padProfit(ret.numero_documento || parentDocNum, 20))
                        .input('numero_control_documento', sql.Char(20), padProfit(docControlSeniat, 20))
                        .input('monto_documento', sql.Decimal(15, 2), Number(ret.monto_documento || meta?.docTotalNeto || 0))
                        .input('base_imponible', sql.Decimal(15, 2), baseImp)
                        .input('monto_ret_imp', sql.Decimal(15, 2), Number(ret.monto_ret_imp || 0))
                        .input('numero_documento_afectado', sql.Char(20), padProfit(docAfectadoSeniat, 20))
                        .input('num_comprobante', sql.Char(14), padProfit((ret.num_comprobante || '').substring(0, 14), 14))
                        .input('monto_excento', sql.Decimal(15, 2), Number(ret.monto_excento || 0))
                        .input('alicuota', sql.Decimal(5, 2), alicuota)
                        .input('reten_tercero', sql.Bit, 0)
                        .input('numero_expediente', sql.Char(15), '               ')
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saCobroRetenIvaReng (
                                reng_num, rowguid_reng_cob, rif_contribuyente, periodo_impositivo, fecha_documento,
                                tipo_operacion, tipo_documento, rif_comprador, numero_documento, numero_control_documento,
                                monto_documento, base_imponible, monto_ret_imp, numero_documento_afectado, num_comprobante,
                                monto_excento, alicuota, reten_tercero, numero_expediente, co_us_in, co_sucu_in, fe_us_in,
                                co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @reng_num, @rowguid_reng_cob, @rif_contribuyente, @periodo_impositivo, @fecha_documento,
                                @tipo_operacion, @tipo_documento, @rif_comprador, @numero_documento, @numero_control_documento,
                                @monto_documento, @base_imponible, @monto_ret_imp, @numero_documento_afectado, @num_comprobante,
                                @monto_excento, @alicuota, @reten_tercero, @numero_expediente, @co_us_in, @co_sucu_in, GETDATE(),
                                @co_us_in, @co_sucu_in, GETDATE(), NEWID()
                            )
                        `);
                }
            }

            // 10. Re-Insertar desgloses de Retenciones de ISLR/Municipal (saCobroRentenReng)
            if (data.retenciones_islr && data.retenciones_islr.length > 0) {
                for (let i = 0; i < data.retenciones_islr.length; i++) {
                    const ret = data.retenciones_islr[i];
                    const parentDocNum = ret.nro_doc_asoc?.trim();
                    const lineGuid = rengDocGuidMap.get(parentDocNum);

                    if (!lineGuid) {
                        throw new Error(`No se encontró el renglón del documento asoc. ${parentDocNum} para la retención de ISLR.`);
                    }

                    await transaction.request()
                        .input('reng_num', sql.Int, 1)
                        .input('rowguid_reng_cob', sql.UniqueIdentifier, lineGuid)
                        .input('co_islr', sql.Char(6), padProfit(ret.co_islr, 6))
                        .input('monto', sql.Decimal(18, 5), Number(ret.monto))
                        .input('monto_reten', sql.Decimal(18, 5), Number(ret.monto_reten))
                        .input('monto_obj', sql.Decimal(18, 5), Number(ret.monto_obj))
                        .input('sustraendo', sql.Decimal(18, 5), Number(ret.sustraendo || 0))
                        .input('porc_retn', sql.Decimal(18, 5), Number(ret.porc_retn))
                        .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                        .query(`
                            INSERT INTO saCobroRentenReng (
                                reng_num, rowguid_reng_cob, co_islr, monto, monto_reten, monto_obj,
                                sustraendo, porc_retn, automatica, co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo,
                                revisado, trasnfe, rowguid, rowguid_fact
                            ) VALUES (
                                @reng_num, @rowguid_reng_cob, @co_islr, @monto, @monto_reten, @monto_obj,
                                @sustraendo, @porc_retn, 0, @co_us_in, @co_sucu_in, GETDATE(), @co_us_in, @co_sucu_in, GETDATE(),
                                NULL, NULL, NEWID(), NULL
                            )
                        `);
                }
            }

            for (const cta of touchedBankAccounts) {
                await syncSaldoBanco(transaction, cta);
            }

            await transaction.commit();
            return {
                success: true,
                doc_num: cob_num,
                ...(movsBanco.length > 0 ? { mov_ban: movsBanco[0].mov_num } : {}),
                ...(movsCaja.length > 0 ? { mov_caja: movsCaja[0].mov_num } : {})
            };

        } catch (err) {
            if (transaction._aborted === false) await transaction.rollback();
            throw err;
        }
    });

    return writeResponse(res, outcome);
});


// ────────────────────────────────────────────────────────────────────────────
// POST /api/v1/cobros/sync-vendedores — Actualiza co_ven en saCobro para igualar al de sus facturas
// ────────────────────────────────────────────────────────────────────────────
router.post('/sync-vendedores', async (req, res) => {
    const outcome = await aggregateWrite(req.sqlAuth, async (pool, srv) => {
        const query = `
            WITH TargetVen AS (
                SELECT 
                    cdr.cob_num,
                    ISNULL(f.co_ven, dv.co_ven) AS target_co_ven,
                    ROW_NUMBER() OVER (
                        PARTITION BY cdr.cob_num 
                        ORDER BY CASE WHEN RTRIM(cdr.co_tipo_doc) = 'FACT' THEN 0 ELSE 1 END, cdr.reng_num ASC
                    ) AS rn
                FROM saCobroDocReng cdr
                LEFT JOIN saFacturaVenta f ON RTRIM(cdr.nro_doc) = RTRIM(f.doc_num) AND RTRIM(cdr.co_tipo_doc) = 'FACT'
                LEFT JOIN saDocumentoVenta dv ON RTRIM(cdr.nro_doc) = RTRIM(dv.nro_doc) AND RTRIM(cdr.co_tipo_doc) = RTRIM(dv.co_tipo_doc)
                WHERE (f.co_ven IS NOT NULL OR dv.co_ven IS NOT NULL)
                  AND RTRIM(ISNULL(f.co_ven, dv.co_ven)) <> ''
            )
            UPDATE c
            SET c.co_ven = tv.target_co_ven,
                c.co_us_mo = 'PROFIT',
                c.fe_us_mo = GETDATE()
            FROM saCobro c
            JOIN TargetVen tv ON c.cob_num = tv.cob_num AND tv.rn = 1
            WHERE RTRIM(c.co_ven) <> RTRIM(tv.target_co_ven);
        `;

        const r = await pool.request().query(query);
        return {
            sede_id: srv.id,
            sede_nombre: srv.name,
            updated_cobros: r.rowsAffected[0] || 0
        };
    });

    return writeResponse(res, outcome);
});

// =========================================================================
// ELIMINAR COBRO
// =========================================================================
const eliminarCobroHandler = async (req, res) => {
    try {
        const { cob_num } = req.params;
        const { sede } = req.query;

        console.log(`🗑️ [COBROS] Petición de eliminación para cobro ${cob_num} (sede: ${sede || 'todas/default'})`);

        const outcome = await executeWrite(sede || null, req.sqlAuth, async (pool, srv) => {
            // 1. Verificar existencia del cobro
            const resCob = await pool.request()
                .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                .query(`
                    SELECT cob_num, anulado, RTRIM(co_cli) AS co_cli, RTRIM(co_sucu_in) AS co_sucu_in
                    FROM saCobro
                    WHERE LTRIM(RTRIM(cob_num)) = LTRIM(RTRIM(@cob_num))
                `);

            if (!resCob.recordset.length) {
                throw new Error(`El cobro "${cob_num}" no existe.`);
            }

            const cob = resCob.recordset[0];
            const sucuCode = cob.co_sucu_in || '01';
            const auditUser = (req.profitUser || 'API').substring(0, 10).toUpperCase();

            // Verificar si este cobro generó un anticipo (AJNM/ADEL) que ya fue aplicado o consumido en otro cobro activo
            const resAdvUsed = await pool.request()
                .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                .query(`
                    SELECT RTRIM(dv.co_tipo_doc) AS co_tipo_doc,
                           RTRIM(dv.nro_doc) AS nro_doc,
                           dv.saldo,
                           dv.total_neto
                    FROM saDocumentoVenta dv
                    WHERE LTRIM(RTRIM(ISNULL(dv.doc_orig, ''))) IN ('COBRO', 'COB')
                      AND LTRIM(RTRIM(ISNULL(dv.nro_orig, ''))) = LTRIM(RTRIM(@cob_num))
                      AND LTRIM(RTRIM(dv.co_tipo_doc)) IN ('AJNM', 'ADEL')
                      AND dv.anulado = 0
                `);
            for (const adv of resAdvUsed.recordset) {
                const resOther = await pool.request()
                    .input('co_tipo_doc', sql.Char(6), padProfit(adv.co_tipo_doc, 6))
                    .input('nro_doc', sql.Char(20), padProfit(adv.nro_doc, 20))
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        SELECT TOP 1 RTRIM(r.cob_num) AS used_cob_num
                        FROM saCobroDocReng r
                        INNER JOIN saCobro c ON c.cob_num = r.cob_num
                        WHERE LTRIM(RTRIM(r.co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                          AND LTRIM(RTRIM(r.nro_doc)) = LTRIM(RTRIM(@nro_doc))
                          AND LTRIM(RTRIM(r.cob_num)) <> LTRIM(RTRIM(@cob_num))
                          AND c.anulado = 0
                          AND ABS(ISNULL(r.mont_cob, 0)) > 0.001
                    `);
                if (resOther.recordset.length > 0) {
                    throw new Error(`No se puede eliminar: el anticipo ${adv.co_tipo_doc} ${adv.nro_doc} generado por este cobro ya fue aplicado en el cobro ${resOther.recordset[0].used_cob_num}.`);
                }
                if (Number(adv.saldo || 0) < Number(adv.total_neto || 0) - 0.01) {
                    throw new Error(`No se puede eliminar: el anticipo ${adv.co_tipo_doc} ${adv.nro_doc} ya fue consumido total o parcialmente.`);
                }
            }

            // 2. Obtener renglones de documentos asociados
            const resReng = await pool.request()
                .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                .query(`
                    SELECT RTRIM(co_tipo_doc) AS co_tipo_doc, RTRIM(nro_doc) AS nro_doc, mont_cob
                    FROM saCobroDocReng
                    WHERE LTRIM(RTRIM(cob_num)) = LTRIM(RTRIM(@cob_num))
                `);

            const transaction = new sql.Transaction(pool);
            await transaction.begin();

            try {
                // 3. Si no estaba anulado, revertir saldo de los documentos cobrados (excluyendo retenciones y diferenciales auto-generados por este mismo cobro)
                if (!cob.anulado) {
                    for (const line of resReng.recordset) {
                        const lineTypeUpper = (line.co_tipo_doc || '').trim().toUpperCase();
                        if (['IVAN', 'IVAP', 'ISLR'].includes(lineTypeUpper)) continue;
                        const totalRebaje = Number(line.mont_cob || 0);
                        if (Math.abs(totalRebaje) > 0.001) {
                            await transaction.request()
                                .input('co_tipo_doc', sql.Char(6), padProfit(line.co_tipo_doc, 6))
                                .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                                .input('rebaje', sql.Decimal(18, 2), totalRebaje)
                                .input('auditUser', sql.Char(6), padProfit(auditUser, 6))
                                .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                                .query(`
                                    UPDATE saDocumentoVenta
                                    SET saldo = saldo + @rebaje,
                                        fe_us_mo = GETDATE(),
                                        co_us_mo = @auditUser
                                    WHERE LTRIM(RTRIM(co_tipo_doc)) = LTRIM(RTRIM(@co_tipo_doc))
                                      AND LTRIM(RTRIM(nro_doc)) = LTRIM(RTRIM(@nro_doc))
                                      AND NOT (LTRIM(RTRIM(ISNULL(doc_orig, ''))) IN ('COBRO', 'COB') AND LTRIM(RTRIM(ISNULL(nro_orig, ''))) = LTRIM(RTRIM(@cob_num)))
                                `);

                            if (line.co_tipo_doc.trim().toUpperCase() === 'FACT') {
                                await transaction.request()
                                    .input('nro_doc', sql.Char(20), padProfit(line.nro_doc, 20))
                                    .input('rebaje', sql.Decimal(18, 2), totalRebaje)
                                    .input('auditUser', sql.Char(6), padProfit(auditUser, 6))
                                    .query(`
                                        UPDATE saFacturaVenta
                                        SET saldo = saldo + @rebaje,
                                            fe_us_mo = GETDATE(),
                                            co_us_mo = @auditUser
                                        WHERE LTRIM(RTRIM(doc_num)) = LTRIM(RTRIM(@nro_doc))
                                    `);
                            }
                        }
                    }

                    // Anular/revertir movimientos de caja
                    try {
                        await transaction.request()
                            .input('sNro_Cobro', sql.Char(20), padProfit(cob_num, 20))
                            .input('sCo_Us_Mo', sql.Char(6), padProfit(auditUser, 6))
                            .input('sCo_Sucu_Mo', sql.Char(6), padProfit(sucuCode, 6))
                            .input('sRevisado', sql.Char(1), null)
                            .input('sTrasnfe', sql.Char(1), null)
                            .execute('pv_ActualizarMovCajaAsocCobroAnular');
                    } catch (eMovCaja) {
                        console.warn(`[ELIMINAR COBRO] pv_ActualizarMovCajaAsocCobroAnular:`, eMovCaja.message);
                    }
                }

                // 4. Eliminar movimientos de banco asociados y recalcular saSaldoBanco
                const resAffectedBankCtas = await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        SELECT DISTINCT RTRIM(cod_cta) AS cod_cta
                        FROM saMovimientoBanco
                        WHERE LTRIM(RTRIM(cob_pag)) = LTRIM(RTRIM(@cob_num))
                          AND origen = 'COB'
                          AND NULLIF(LTRIM(RTRIM(cod_cta)), '') IS NOT NULL
                    `);

                await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        DELETE FROM saMovimientoBanco
                        WHERE LTRIM(RTRIM(cob_pag)) = LTRIM(RTRIM(@cob_num)) AND origen = 'COB';
                    `);

                for (const row of resAffectedBankCtas.recordset) {
                    await syncSaldoBanco(transaction, row.cod_cta);
                }

                // 5. Eliminar renglones de retención de IVA e ISLR asociados al cobro (hijos de saCobroDocReng)
                await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        DELETE ri
                        FROM saCobroRetenIvaReng ri
                        INNER JOIN saCobroDocReng cdr ON ri.rowguid_reng_cob = cdr.rowguid
                        WHERE LTRIM(RTRIM(cdr.cob_num)) = LTRIM(RTRIM(@cob_num));

                        DELETE rn
                        FROM saCobroRentenReng rn
                        INNER JOIN saCobroDocReng cdr ON rn.rowguid_reng_cob = cdr.rowguid
                        WHERE LTRIM(RTRIM(cdr.cob_num)) = LTRIM(RTRIM(@cob_num));
                    `);

                // 6. Eliminar formas de pago (saCobroTPReng) y giros (saGiroVenta)
                await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        DELETE FROM saCobroTPReng WHERE LTRIM(RTRIM(cob_num)) = LTRIM(RTRIM(@cob_num));
                        DELETE FROM saGiroVenta WHERE LTRIM(RTRIM(cob_num)) = LTRIM(RTRIM(@cob_num));
                    `);

                // 7. Eliminar renglones de documentos (saCobroDocReng)
                // DEBE eliminarse antes de saDocumentoVenta para evitar violación de FK_saCobroDocReng_saDocumentoVenta
                await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        DELETE FROM saCobroDocReng WHERE LTRIM(RTRIM(cob_num)) = LTRIM(RTRIM(@cob_num));
                    `);

                // 8. Eliminar cabecera (saCobro)
                await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        DELETE FROM saCobro WHERE LTRIM(RTRIM(cob_num)) = LTRIM(RTRIM(@cob_num));
                    `);

                // 9. Ahora sí: Eliminar documentos de retención o diferenciales creados por el cobro en saDocumentoVenta
                await transaction.request()
                    .input('cob_num', sql.Char(20), padProfit(cob_num, 20))
                    .query(`
                        DELETE FROM saDocumentoVentaInfoIGTF
                        WHERE rowguid IN (
                            SELECT rowguid FROM saDocumentoVenta
                            WHERE LTRIM(RTRIM(DOC_ORIG)) IN ('COBRO', 'COB') AND LTRIM(RTRIM(NRO_ORIG)) = LTRIM(RTRIM(@cob_num))
                        );

                        DELETE dvr
                        FROM saDocumentoVentaReng dvr
                        INNER JOIN saDocumentoVenta dv ON dvr.co_tipo_doc = dv.co_tipo_doc AND dvr.nro_doc = dv.nro_doc
                        WHERE LTRIM(RTRIM(dv.DOC_ORIG)) IN ('COBRO', 'COB') AND LTRIM(RTRIM(dv.NRO_ORIG)) = LTRIM(RTRIM(@cob_num));

                        DELETE FROM saDocumentoVenta
                        WHERE LTRIM(RTRIM(DOC_ORIG)) IN ('COBRO', 'COB') AND LTRIM(RTRIM(NRO_ORIG)) = LTRIM(RTRIM(@cob_num));
                    `);

                await transaction.commit();
                return { success: true, cob_num, message: `Cobro ${cob_num} eliminado exitosamente.` };
            } catch (err) {
                if (transaction._aborted === false) await transaction.rollback();
                throw err;
            }
        });

        return writeResponse(res, outcome);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error al eliminar cobro.', error: error.message });
    }
};

router.delete('/:cob_num', eliminarCobroHandler);
router.post('/:cob_num/eliminar', eliminarCobroHandler);

module.exports = router;
