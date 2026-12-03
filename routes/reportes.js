const express = require('express');
const router = express.Router();
const { sql, getPool, getServers, getExchangeRate } = require('../db');
const { buildArticleSearchFilter, bindSearchParams } = require('../helpers/articleSearch');

/**
 * @swagger
 * tags:
 *   name: Reportes
 *   description: Reportes de negocio y análisis en tiempo real
 */

/**
 * @swagger
 * /api/v1/reportes/cxc:
 *   get:
 *     summary: Obtiene cuentas por cobrar pendientes (CxC) con saldos y métricas asociadas
 *     tags: [Reportes]
 *     parameters:
 *       - in: query
 *         name: page
 *         schema: { type: integer, default: 1 }
 *       - in: query
 *         name: limit
 *         schema: { type: integer, default: 10 }
 *       - in: query
 *         name: search
 *         schema: { type: string }
 *       - in: query
 *         name: co_ven
 *         schema: { type: string }
 *       - in: query
 *         name: tipo_doc
 *         schema: { type: string }
 *       - in: query
 *         name: status
 *         schema: { type: string, enum: [all, vencidos, por_vencer] }
 *       - in: query
 *         name: sede
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Listado paginado de CxC con métricas
 */
router.get('/cxc', async (req, res) => {
    console.log('============= [REPORTES/CXC HIT] =============');
    console.log('[REPORTES/CXC] QUERY COMPLETO:', JSON.stringify(req.query));
    try {
        const page = parseInt(req.query.page) || 1;
        const limit = parseInt(req.query.limit) || 10;
        const search = (req.query.search || "").trim();
        const co_ven = (req.query.co_ven || "").trim();
        const co_us_in = (req.query.co_us_in || "").trim();
        const tipo_doc = (req.query.tipo_doc || "").trim();
        const status = req.query.status || "all"; // all, vencidos, por_vencer
        const sede = req.query.sede || "";

        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        if (targets.length === 0) {
            return res.status(200).json({
                success: true,
                metrics: {
                    total_outstanding_usd: 0,
                    total_outstanding_bs: 0,
                    total_overdue_usd: 0,
                    total_overdue_bs: 0,
                    total_upcoming_usd: 0,
                    total_upcoming_bs: 0,
                    doc_count: 0
                },
                data: [],
                page,
                limit,
                total_items: 0,
                total_pages: 0
            });
        }

        // Obtener tasa de cambio actual para conversiones
        let currentRate = 50.0; // Tasa fallback
        try {
            const firstPool = await getPool(targets[0].id, req.sqlAuth);
            const rateValue = await getExchangeRate(firstPool);
            if (rateValue && typeof rateValue === 'number' && rateValue > 0) {
                currentRate = rateValue;
            }
            console.log('[REPORTES/CXC] Tasa actual obtenida:', currentRate);
        } catch (e) {
            console.warn('[REPORTES/CXC] No se pudo obtener tasa oficial, usando fallback:', currentRate);
        }

        const allData = await Promise.all(targets.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const r = pool.request();
                
                let whereClauses = ["d.saldo <> 0 AND d.anulado = 0"];

                if (search !== "") {
                    r.input('search', sql.VarChar, `%${search}%`);
                    whereClauses.push("(d.nro_doc LIKE @search OR d.co_cli LIKE @search OR c.cli_des LIKE @search)");
                }

                const userFilter = co_us_in || co_ven;
                if (userFilter !== "") {
                    r.input('user_filter', sql.VarChar, userFilter.toUpperCase());
                    whereClauses.push("(LTRIM(RTRIM(d.co_us_in)) = @user_filter OR LTRIM(RTRIM(d.co_ven)) = @user_filter)");
                }

                if (tipo_doc !== "" && tipo_doc !== "all") {
                    r.input('tipo_doc', sql.VarChar, tipo_doc.toUpperCase());
                    whereClauses.push("LTRIM(RTRIM(d.co_tipo_doc)) = @tipo_doc");
                }

                if (status === "vencidos") {
                    whereClauses.push("CAST(d.fec_venc AS DATE) < CAST(GETDATE() AS DATE)");
                } else if (status === "por_vencer") {
                    whereClauses.push("CAST(d.fec_venc AS DATE) >= CAST(GETDATE() AS DATE)");
                }

                const whereSQL = whereClauses.join(" AND ");
                const querySQL = `
                    SELECT 
                        RTRIM(d.nro_doc) AS nro_doc, 
                        RTRIM(d.co_tipo_doc) AS co_tipo_doc, 
                        RTRIM(d.co_cli) AS co_cli, 
                        RTRIM(c.cli_des) AS cli_des,
                        d.fec_emis, 
                        d.fec_venc, 
                        d.total_neto, 
                        d.saldo, 
                        d.anulado, 
                        RTRIM(d.co_ven) AS co_ven, 
                        RTRIM(d.co_mone) AS co_mone, 
                        d.tasa AS doc_tasa,
                        COALESCE(
                            (
                                SELECT TOP 1 orig.tasa 
                                FROM saDocumentoVenta orig 
                                WHERE orig.nro_doc = d.nro_orig 
                                  AND orig.co_tipo_doc = d.doc_orig 
                                  AND orig.co_cli = d.co_cli
                            ),
                            (
                                SELECT TOP 1 fact.tasa 
                                FROM saDocumentoVenta fact 
                                WHERE fact.co_tipo_doc = 'FACT' 
                                  AND fact.co_cli = d.co_cli
                                  AND fact.nro_doc = (
                                      SELECT TOP 1 r.num_doc 
                                      FROM saDevolucionClienteReng r 
                                      WHERE r.doc_num = d.nro_orig
                                  )
                            )
                        ) AS tasa_doc_orig,
                        RTRIM(d.nro_orig) AS nro_orig,
                        RTRIM(d.doc_orig) AS doc_orig,
                        (
                            SELECT TOP 1 RTRIM(r.tipo_doc)
                            FROM saDevolucionClienteReng r
                            WHERE r.doc_num = d.nro_orig
                        ) AS devol_tipo_doc,
                        (
                            SELECT TOP 1 RTRIM(r.num_doc)
                            FROM saDevolucionClienteReng r
                            WHERE r.doc_num = d.nro_orig
                        ) AS devol_num_doc,
                        (
                            SELECT TOP 1 t.tasa_v
                            FROM saTasa t
                            WHERE LTRIM(RTRIM(t.co_mone)) IN ('USD', 'US$', 'US')
                              AND CONVERT(VARCHAR(10), t.fecha, 120) <= CONVERT(VARCHAR(10), COALESCE(
                                  (SELECT TOP 1 orig.fec_emis 
                                   FROM saDocumentoVenta orig 
                                   WHERE orig.nro_doc = d.nro_orig 
                                     AND orig.co_tipo_doc = d.doc_orig 
                                     AND orig.co_cli = d.co_cli),
                                  d.fec_emis
                              ), 120)
                            ORDER BY t.fecha DESC
                        ) AS tasa_bcv_fecha
                    FROM saDocumentoVenta d
                    LEFT JOIN saCliente c ON d.co_cli = c.co_cli
                    WHERE ${whereSQL}
                    ORDER BY d.fec_emis DESC
                `;

                const resData = await r.query(querySQL);
                return resData.recordset.map(row => {
                    const rowMone = (row.co_mone || "").trim().toUpperCase();
                    const docType = (row.co_tipo_doc || "").trim().toUpperCase();
                    let docTasaVal = parseFloat(row.doc_tasa) || 0.0;
                    const tasaDocOrig = parseFloat(row.tasa_doc_orig) || 0.0;
                    
                    if (['N/CR', 'NCR'].includes(docType) && tasaDocOrig > 1.0) {
                        docTasaVal = tasaDocOrig;
                    }
                    
                    const rowTasa = (docTasaVal > 1.0) ? docTasaVal : (parseFloat(row.tasa_bcv_fecha) || currentRate || 1.0);
                    const saldo = parseFloat(row.saldo) || 0.0;
                    const total = parseFloat(row.total_neto) || 0.0;

                    const isNegative = ['FACT', 'AJPA', 'IVANP', 'N/DB', 'NDEB', 'IVAP', 'GIRO'].includes(docType);

                    // El saldo y total siempre se almacenan en BS en saDocumentoVenta (moneda base bolívares en Profit)
                    const saldoBs = isNegative ? -saldo : saldo;
                    const saldoUsd = isNegative ? -saldo / (rowTasa > 0 ? rowTasa : 1.0) : saldo / (rowTasa > 0 ? rowTasa : 1.0);
                    const totalBs = isNegative ? -total : total;
                    const totalUsd = isNegative ? -total / (rowTasa > 0 ? rowTasa : 1.0) : total / (rowTasa > 0 ? rowTasa : 1.0);

                    // Calcular días de retraso / vencimiento
                    const today = new Date();
                    const fecVenc = new Date(row.fec_venc);
                    const diffTime = today.getTime() - fecVenc.getTime();
                    const diffDays = Math.ceil(diffTime / (1000 * 60 * 60 * 24));
                    const isVencido = isNegative && diffDays > 0;

                    const docOrig = (row.doc_orig || "").trim().toUpperCase();
                    const nroOrig = (row.nro_orig || "").trim();
                    const devolTipoDoc = (row.devol_tipo_doc || "").trim();
                    const devolNumDoc = (row.devol_num_doc || "").trim();

                    const finalDocOrig = docOrig === 'DEVO' && devolTipoDoc ? devolTipoDoc : docOrig;
                    const finalNroOrig = docOrig === 'DEVO' && devolNumDoc ? devolNumDoc : nroOrig;

                    return {
                        nro_doc: row.nro_doc,
                        co_tipo_doc: row.co_tipo_doc,
                        co_cli: row.co_cli,
                        cli_des: row.cli_des || 'Cliente Desconocido',
                        fec_emis: row.fec_emis,
                        fec_venc: row.fec_venc,
                        co_mone: rowMone,
                        tasa: rowTasa,
                        total_original: isNegative ? -total : total,
                        saldo_original: isNegative ? -saldo : saldo,
                        total_usd: parseFloat(totalUsd.toFixed(2)),
                        total_bs: parseFloat(totalBs.toFixed(2)),
                        saldo_usd: parseFloat(saldoUsd.toFixed(2)),
                        saldo_bs: parseFloat(saldoBs.toFixed(2)),
                        co_ven: row.co_ven,
                        dias_vencidos: isVencido ? diffDays : 0,
                        vencido: isVencido,
                        sede_id: srv.id,
                        sede_nombre: srv.name,
                        nro_orig: finalNroOrig,
                        doc_orig: finalDocOrig
                    };
                });
            } catch (e) {
                console.error(`[REPORTES/CXC] Error en sede ${srv.id}:`, e.message);
                return [];
            }
        }));

        // Combinar datos de todas las sedes
        const combined = [].concat(...allData);

        // Calcular métricas agregadas globales
        let totalOutstandingUsd = 0;
        let totalOutstandingBs = 0;
        let totalOverdueUsd = 0;
        let totalOverdueBs = 0;
        let totalUpcomingUsd = 0;
        let totalUpcomingBs = 0;

        combined.forEach(doc => {
            totalOutstandingUsd += doc.saldo_usd;
            totalOutstandingBs += doc.saldo_bs;
            if (doc.vencido) {
                totalOverdueUsd += doc.saldo_usd;
                totalOverdueBs += doc.saldo_bs;
            } else {
                totalUpcomingUsd += doc.saldo_usd;
                totalUpcomingBs += doc.saldo_bs;
            }
        });

        // Ordenar combinados por fecha de emisión descendente
        combined.sort((a, b) => new Date(b.fec_emis) - new Date(a.fec_emis));

        // Paginación manual
        const totalItems = combined.length;
        const offset = (page - 1) * limit;
        const paginatedData = combined.slice(offset, offset + limit);

        return res.status(200).json({
            success: true,
            metrics: {
                total_outstanding_usd: parseFloat(totalOutstandingUsd.toFixed(2)),
                total_outstanding_bs: parseFloat(totalOutstandingBs.toFixed(2)),
                total_overdue_usd: parseFloat(totalOverdueUsd.toFixed(2)),
                total_overdue_bs: parseFloat(totalOverdueBs.toFixed(2)),
                total_upcoming_usd: parseFloat(totalUpcomingUsd.toFixed(2)),
                total_upcoming_bs: parseFloat(totalUpcomingBs.toFixed(2)),
                doc_count: totalItems
            },
            data: paginatedData,
            page,
            limit,
            total_items: totalItems,
            total_pages: Math.ceil(totalItems / limit)
        });

    } catch (error) {
        console.error('[REPORTES/CXC GLOBAL ERROR]:', error.message);
        res.status(500).json({ success: false, message: 'Error general al generar reporte CxC.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/reportes/cxp:
 *   get:
 *     summary: Obtiene cuentas por pagar pendientes (CxP) con saldos y métricas asociadas
 *     tags: [Reportes]
 *     parameters:
 *       - in: query
 *         name: page
 *         schema: { type: integer, default: 1 }
 *       - in: query
 *         name: limit
 *         schema: { type: integer, default: 10 }
 *       - in: query
 *         name: search
 *         schema: { type: string }
 *       - in: query
 *         name: tipo_doc
 *         schema: { type: string }
 *       - in: query
 *         name: status
 *         schema: { type: string, enum: [all, vencidos, por_vencer] }
 *       - in: query
 *         name: sede
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Listado paginado de CxP con métricas
 */
router.get('/cxp', async (req, res) => {
    console.log('============= [REPORTES/CXP HIT] =============');
    console.log('[REPORTES/CXP] QUERY COMPLETO:', JSON.stringify(req.query));
    try {
        const page = parseInt(req.query.page) || 1;
        const limit = parseInt(req.query.limit) || 10;
        const search = (req.query.search || "").trim();
        const co_us_in = (req.query.co_us_in || "").trim();
        const tipo_doc = (req.query.tipo_doc || "").trim();
        const status = req.query.status || "all"; // all, vencidos, por_vencer
        const sede = req.query.sede || "";

        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        if (targets.length === 0) {
            return res.status(200).json({
                success: true,
                metrics: {
                    total_outstanding_usd: 0,
                    total_outstanding_bs: 0,
                    total_overdue_usd: 0,
                    total_overdue_bs: 0,
                    total_upcoming_usd: 0,
                    total_upcoming_bs: 0,
                    doc_count: 0
                },
                data: [],
                page,
                limit,
                total_items: 0,
                total_pages: 0
            });
        }

        // Obtener tasa de cambio actual para conversiones
        let currentRate = 50.0;
        try {
            const firstPool = await getPool(targets[0].id, req.sqlAuth);
            const rateValue = await getExchangeRate(firstPool);
            if (rateValue && typeof rateValue === 'number' && rateValue > 0) {
                currentRate = rateValue;
            }
            console.log('[REPORTES/CXP] Tasa actual obtenida:', currentRate);
        } catch (e) {
            console.warn('[REPORTES/CXP] No se pudo obtener tasa oficial, usando fallback:', currentRate);
        }

        const allData = await Promise.all(targets.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const r = pool.request();
                
                let whereClauses = ["d.saldo <> 0 AND d.anulado = 0"];

                if (search !== "") {
                    r.input('search', sql.VarChar, `%${search}%`);
                    whereClauses.push("(d.nro_doc LIKE @search OR d.co_prov LIKE @search OR p.prov_des LIKE @search)");
                }

                if (co_us_in !== "") {
                    r.input('co_us_in', sql.VarChar, co_us_in.toUpperCase());
                    whereClauses.push("LTRIM(RTRIM(d.co_us_in)) = @co_us_in");
                }

                if (tipo_doc !== "" && tipo_doc !== "all") {
                    r.input('tipo_doc', sql.VarChar, tipo_doc.toUpperCase());
                    whereClauses.push("LTRIM(RTRIM(d.co_tipo_doc)) = @tipo_doc");
                }

                if (status === "vencidos") {
                    whereClauses.push("CAST(d.fec_venc AS DATE) < CAST(GETDATE() AS DATE)");
                } else if (status === "por_vencer") {
                    whereClauses.push("CAST(d.fec_venc AS DATE) >= CAST(GETDATE() AS DATE)");
                }

                const whereSQL = whereClauses.join(" AND ");
                const querySQL = `
                    SELECT 
                        RTRIM(d.nro_doc) AS nro_doc, 
                        RTRIM(d.co_tipo_doc) AS co_tipo_doc, 
                        RTRIM(d.co_prov) AS co_prov, 
                        RTRIM(p.prov_des) AS prov_des,
                        d.fec_emis, 
                        d.fec_venc, 
                        d.total_neto, 
                        d.saldo, 
                        d.anulado, 
                        RTRIM(d.co_mone) AS co_mone, 
                        d.tasa AS doc_tasa,
                        COALESCE(
                            (
                                SELECT TOP 1 orig.tasa 
                                FROM saDocumentoCompra orig 
                                WHERE orig.nro_doc = d.nro_orig 
                                  AND orig.co_tipo_doc = d.doc_orig 
                                  AND orig.co_prov = d.co_prov
                            ),
                            (
                                SELECT TOP 1 fact.tasa 
                                FROM saDocumentoCompra fact 
                                WHERE fact.co_tipo_doc = 'FACT' 
                                  AND fact.co_prov = d.co_prov
                                  AND fact.nro_doc = (
                                      SELECT TOP 1 r.num_doc 
                                      FROM saDevolucionProveedorReng r 
                                      WHERE r.doc_num = d.nro_orig
                                  )
                            )
                        ) AS tasa_doc_orig,
                        RTRIM(d.nro_orig) AS nro_orig,
                        RTRIM(d.doc_orig) AS doc_orig,
                        RTRIM(d.campo8) AS campo8,
                        RTRIM(d.campo7) AS campo7,
                        RTRIM(d.campo1) AS campo1,
                        RTRIM(d.campo2) AS campo2,
                        RTRIM(d.campo3) AS campo3,
                        (
                            SELECT TOP 1 t.tasa_v
                            FROM saTasa t
                            WHERE LTRIM(RTRIM(t.co_mone)) IN ('USD', 'US$', 'US')
                              AND CONVERT(VARCHAR(10), t.fecha, 120) <= CONVERT(VARCHAR(10), COALESCE(
                                  (SELECT TOP 1 orig.fec_emis 
                                   FROM saDocumentoCompra orig 
                                   WHERE orig.nro_doc = d.nro_orig 
                                     AND orig.co_tipo_doc = d.doc_orig 
                                     AND orig.co_prov = d.co_prov),
                                  d.fec_emis
                              ), 120)
                            ORDER BY t.fecha DESC
                        ) AS tasa_bcv_fecha
                    FROM saDocumentoCompra d
                    LEFT JOIN saProveedor p ON d.co_prov = p.co_prov
                    WHERE ${whereSQL}
                    ORDER BY d.fec_emis DESC
                `;

                const resData = await r.query(querySQL);
                return resData.recordset.map(row => {
                    const rowMone = (row.co_mone || "").trim().toUpperCase();
                    const saldo = parseFloat(row.saldo) || 0.0;
                    const total = parseFloat(row.total_neto) || 0.0;

                    // Validar expiración diaria de la tasa (campo7 debe ser la fecha de hoy local 'YYYY-MM-DD')
                    const now = new Date();
                    const offset = now.getTimezoneOffset();
                    const localNow = new Date(now.getTime() - (offset * 60 * 1000));
                    const todayStr = localNow.toISOString().split('T')[0];
                    const rateDateStr = (row.campo7 || "").trim();

                    let tasaProv = 0.0;
                    if (rateDateStr === todayStr) {
                        tasaProv = parseFloat(row.campo8) || 0.0;
                    }

                    const docType = (row.co_tipo_doc || "").trim().toUpperCase();
                    // Facturas, ajustes de pagar y retenciones/otros débitos son negativos (deben restarse de los haberes / crédito)
                    const isNegative = ['FACT', 'AJPA', 'IVANP', 'N/DB', 'NDEB', 'IVAP', 'GIRO'].includes(docType);

                    let docTasaVal = parseFloat(row.doc_tasa) || 0.0;
                    const tasaDocOrig = parseFloat(row.tasa_doc_orig) || 0.0;
                    
                    if (['N/CR', 'NCR'].includes(docType) && tasaDocOrig > 1.0) {
                        docTasaVal = tasaDocOrig;
                    }
                    
                    const bcvTasa = (docTasaVal > 1.0) ? docTasaVal : (parseFloat(row.tasa_bcv_fecha) || currentRate || 1.0);
                    const conversionRate = bcvTasa;

                    const saldoUsd = parseFloat((isNegative ? -saldo / conversionRate : saldo / conversionRate).toFixed(2));
                    const totalUsd = parseFloat((isNegative ? -total / conversionRate : total / conversionRate).toFixed(2));

                    const saldoBs = tasaProv > 0 
                        ? parseFloat((saldoUsd * tasaProv).toFixed(2)) 
                        : parseFloat((saldoUsd * bcvTasa).toFixed(2));

                    const totalBs = parseFloat((totalUsd * bcvTasa).toFixed(2));

                    const today = new Date();
                    const fecVenc = new Date(row.fec_venc);
                    const diffTime = today.getTime() - fecVenc.getTime();
                    const diffDays = Math.ceil(diffTime / (1000 * 60 * 60 * 24));
                    // Solo los documentos de débito (negativos) se vencen
                    const isVencido = isNegative && diffDays > 0;

                    return {
                        nro_doc: row.nro_doc,
                        co_tipo_doc: row.co_tipo_doc,
                        co_prov: row.co_prov,
                        prov_des: row.prov_des || 'Proveedor Desconocido',
                        fec_emis: row.fec_emis,
                        fec_venc: row.fec_venc,
                        co_mone: rowMone,
                        tasa: bcvTasa,
                        tasa_proveedor: tasaProv > 0 ? tasaProv : null,
                        total_original: parseFloat((totalUsd * bcvTasa).toFixed(2)),
                        saldo_original: parseFloat((saldoUsd * bcvTasa).toFixed(2)),
                        total_usd: totalUsd,
                        total_bs: totalBs,
                        saldo_usd: saldoUsd,
                        saldo_bs: saldoBs,
                        dias_vencidos: isVencido ? diffDays : 0,
                        vencido: isVencido,
                        sede_id: srv.id,
                        sede_nombre: srv.name,
                        nro_orig: (row.nro_orig || "").trim(),
                        doc_orig: (row.doc_orig || "").trim(),
                        campo1: row.campo1 ? parseFloat(row.campo1) || 0.0 : 0.0,
                        campo2: row.campo2 ? parseFloat(row.campo2) || 0.0 : 0.0,
                        campo3: row.campo3 ? parseFloat(row.campo3) || 0.0 : 0.0
                    };
                });
            } catch (e) {
                console.error(`[REPORTES/CXP] Error en sede ${srv.id}:`, e.message);
                return [];
            }
        }));

        const combined = [].concat(...allData);

        let totalOutstandingUsd = 0;
        let totalOutstandingBs = 0;
        let totalOverdueUsd = 0;
        let totalOverdueBs = 0;
        let totalUpcomingUsd = 0;
        let totalUpcomingBs = 0;

        combined.forEach(doc => {
            totalOutstandingUsd += doc.saldo_usd;
            totalOutstandingBs += doc.saldo_bs;
            if (doc.vencido) {
                totalOverdueUsd += doc.saldo_usd;
                totalOverdueBs += doc.saldo_bs;
            } else {
                totalUpcomingUsd += doc.saldo_usd;
                totalUpcomingBs += doc.saldo_bs;
            }
        });

        combined.sort((a, b) => new Date(b.fec_emis) - new Date(a.fec_emis));

        const totalItems = combined.length;
        const offset = (page - 1) * limit;
        const paginatedData = combined.slice(offset, offset + limit);

        return res.status(200).json({
            success: true,
            metrics: {
                total_outstanding_usd: parseFloat(totalOutstandingUsd.toFixed(2)),
                total_outstanding_bs: parseFloat(totalOutstandingBs.toFixed(2)),
                total_overdue_usd: parseFloat(totalOverdueUsd.toFixed(2)),
                total_overdue_bs: parseFloat(totalOverdueBs.toFixed(2)),
                total_upcoming_usd: parseFloat(totalUpcomingUsd.toFixed(2)),
                total_upcoming_bs: parseFloat(totalUpcomingBs.toFixed(2)),
                doc_count: totalItems
            },
            data: paginatedData,
            page,
            limit,
            total_items: totalItems,
            total_pages: Math.ceil(totalItems / limit)
        });

    } catch (error) {
        console.error('[REPORTES/CXP GLOBAL ERROR]:', error.message);
        res.status(500).json({ success: false, message: 'Error general al generar reporte CxP.', error: error.message });
    }
});

router.get('/cuenta-detallada', async (req, res) => {
    console.log('============= [REPORTES/CUENTA-DETALLADA HIT] =============');
    console.log('[REPORTES/CUENTA-DETALLADA] QUERY:', JSON.stringify(req.query));
    try {
        const page = parseInt(req.query.page) || 1;
        const limit = parseInt(req.query.limit) || 10;
        const search = (req.query.search || "").trim();
        const co_ven = (req.query.co_ven || "").trim();
        const co_us_in = (req.query.co_us_in || "").trim();
        const status = req.query.status || "all";
        const sede = req.query.sede || "";

        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        if (targets.length === 0) {
            return res.status(200).json({
                success: true,
                metrics: {
                    total_outstanding_usd: 0,
                    total_outstanding_bs: 0,
                    doc_count: 0
                },
                data: [],
                page,
                limit,
                total_items: 0,
                total_pages: 0
            });
        }

        let currentRate = 50.0;
        try {
            const firstPool = await getPool(targets[0].id, req.sqlAuth);
            const rateValue = await getExchangeRate(firstPool);
            if (rateValue && typeof rateValue === 'number' && rateValue > 0) {
                currentRate = rateValue;
            }
        } catch (e) {
            console.warn('[REPORTES/CUENTA-DETALLADA] Error getting exchange rate:', e.message);
        }

        const allData = await Promise.all(targets.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const r = pool.request();

                // Precargar tasas históricas en memoria para evitar costosos subqueries correlacionados
                let historicalRates = [];
                try {
                    const tasasRes = await pool.request().query(`
                        SELECT 
                            CONVERT(VARCHAR(10), fecha, 120) AS fecha_date,
                            fecha, 
                            tasa_v 
                        FROM saTasa 
                        WHERE LTRIM(RTRIM(co_mone)) IN ('USD', 'US$', 'US')
                        ORDER BY fecha DESC
                    `);
                    historicalRates = tasasRes.recordset.map(t => ({
                        dateStr: t.fecha_date || (t.fecha ? new Date(t.fecha).toISOString().substring(0, 10) : ''),
                        tasa: parseFloat(t.tasa_v) || 1.0
                    }));
                } catch (eTasa) {
                    console.warn(`[REPORTES/CUENTA-DETALLADA] Error precargando saTasa en sede ${srv.id}:`, eTasa.message);
                }

                function getHistoricalRate(dateVal) {
                    if (!dateVal || historicalRates.length === 0) return null;
                    let targetDateStr = '';
                    if (typeof dateVal === 'string') {
                        targetDateStr = dateVal.substring(0, 10);
                    } else if (dateVal instanceof Date) {
                        const y = dateVal.getFullYear();
                        const m = String(dateVal.getMonth() + 1).padStart(2, '0');
                        const d = String(dateVal.getDate()).padStart(2, '0');
                        targetDateStr = `${y}-${m}-${d}`;
                    } else {
                        targetDateStr = String(dateVal).substring(0, 10);
                    }
                    if (!targetDateStr) return null;
                    // Al ordenar por fecha DESC, el primer registro donde dateStr <= targetDateStr
                    // corresponde a la última tasa registrada en ese día o en el día previo más cercano.
                    const found = historicalRates.find(r => r.dateStr <= targetDateStr);
                    return found ? found.tasa : null;
                }
                
                let whereClauses = [];

                if (search !== "") {
                    r.input('search', sql.VarChar, `%${search}%`);
                    whereClauses.push("(d.nro_doc LIKE @search OR d.co_cli LIKE @search OR d.cli_des LIKE @search)");
                }

                const userFilter = co_us_in || co_ven;
                if (userFilter !== "") {
                    r.input('user_filter', sql.VarChar, userFilter.toUpperCase());
                    whereClauses.push("(LTRIM(RTRIM(d.co_us_in)) = @user_filter OR LTRIM(RTRIM(d.co_ven)) = @user_filter)");
                }

                if (status === "vencidos") {
                    whereClauses.push("d.saldo > 0 AND d.anulado = 0 AND CAST(d.fec_venc AS DATE) < CAST(GETDATE() AS DATE)");
                } else if (status === "por_vencer") {
                    whereClauses.push("d.saldo > 0 AND d.anulado = 0 AND CAST(d.fec_venc AS DATE) >= CAST(GETDATE() AS DATE)");
                }

                const whereSQL = whereClauses.length > 0 ? "WHERE " + whereClauses.join(" AND ") : "";
                const querySQL = `
                    SELECT 
                        d.nro_doc, 
                        d.co_tipo_doc, 
                        d.co_cli, 
                        d.cli_des,
                        d.fec_emis, 
                        CONVERT(VARCHAR(10), d.fec_emis, 120) AS fec_emis_date,
                        d.fec_venc, 
                        d.total_neto, 
                        d.saldo, 
                        d.anulado, 
                        d.co_ven, 
                        d.co_us_in,
                        d.co_mone, 
                        d.doc_tasa,
                        d.tasa_doc_orig,
                        d.nro_orig,
                        d.doc_orig,
                        d.doc_tipo_pagado,
                        d.devol_tipo_doc,
                        d.devol_num_doc,
                        d.source_table
                    FROM (
                        SELECT 
                            RTRIM(d.nro_doc) AS nro_doc, 
                            RTRIM(d.co_tipo_doc) AS co_tipo_doc, 
                            RTRIM(d.co_cli) AS co_cli, 
                            RTRIM(c.cli_des) AS cli_des,
                            d.fec_emis, 
                            d.fec_venc, 
                            d.total_neto, 
                            d.saldo, 
                            d.anulado, 
                            RTRIM(d.co_ven) AS co_ven, 
                            RTRIM(d.co_us_in) AS co_us_in,
                            RTRIM(d.co_mone) AS co_mone, 
                            d.tasa AS doc_tasa,
                            CASE 
                                WHEN d.co_tipo_doc IN ('N/CR', 'NCR') THEN
                                    COALESCE(
                                        (
                                            SELECT TOP 1 orig.tasa 
                                            FROM saDocumentoVenta orig 
                                            WHERE orig.nro_doc = d.nro_orig 
                                              AND orig.co_tipo_doc = d.doc_orig 
                                              AND orig.co_cli = d.co_cli
                                        ),
                                        (
                                            SELECT TOP 1 fact.tasa 
                                            FROM saDocumentoVenta fact 
                                            WHERE fact.co_tipo_doc = 'FACT' 
                                              AND fact.co_cli = d.co_cli
                                              AND fact.nro_doc = (
                                                  SELECT TOP 1 r.num_doc 
                                                  FROM saDevolucionClienteReng r 
                                                  WHERE r.doc_num = d.nro_orig
                                              )
                                        )
                                    )
                                ELSE NULL
                            END AS tasa_doc_orig,
                            RTRIM(d.nro_orig) AS nro_orig,
                            RTRIM(d.doc_orig) AS doc_orig,
                            RTRIM(d.co_tipo_doc) AS doc_tipo_pagado,
                            CASE 
                                WHEN RTRIM(d.doc_orig) = 'DEVO' THEN
                                    (
                                        SELECT TOP 1 RTRIM(r.tipo_doc)
                                        FROM saDevolucionClienteReng r
                                        WHERE r.doc_num = d.nro_orig
                                    )
                                ELSE NULL
                            END AS devol_tipo_doc,
                            CASE 
                                WHEN RTRIM(d.doc_orig) = 'DEVO' THEN
                                    (
                                        SELECT TOP 1 RTRIM(r.num_doc)
                                        FROM saDevolucionClienteReng r
                                        WHERE r.doc_num = d.nro_orig
                                    )
                                ELSE NULL
                            END AS devol_num_doc,
                            'DOC' AS source_table
                        FROM saDocumentoVenta d
                        LEFT JOIN saCliente c ON d.co_cli = c.co_cli

                        UNION ALL

                        SELECT 
                            RTRIM(cob.cob_num) AS nro_doc, 
                            'COBR' AS co_tipo_doc, 
                            RTRIM(cob.co_cli) AS co_cli, 
                            RTRIM(c.cli_des) AS cli_des,
                            cob.fecha AS fec_emis, 
                            cob.fecha AS fec_venc, 
                            reng.mont_cob AS total_neto, 
                            reng.mont_cob AS saldo, 
                            cob.anulado, 
                            RTRIM(cob.co_ven) AS co_ven, 
                            RTRIM(cob.co_us_in) AS co_us_in,
                            RTRIM(cob.co_mone) AS co_mone, 
                            cob.tasa AS doc_tasa,
                            (
                                SELECT TOP 1 orig.tasa 
                                FROM saDocumentoVenta orig 
                                WHERE orig.nro_doc = reng.nro_doc 
                                  AND orig.co_tipo_doc = reng.co_tipo_doc 
                                  AND orig.co_cli = cob.co_cli
                                  AND CONVERT(VARCHAR(10), orig.fec_emis, 120) = CONVERT(VARCHAR(10), cob.fecha, 120)
                            ) AS tasa_doc_orig,
                            RTRIM(reng.nro_doc) AS nro_orig,
                            RTRIM(reng.co_tipo_doc) AS doc_orig,
                            RTRIM(reng.co_tipo_doc) AS doc_tipo_pagado,
                            NULL AS devol_tipo_doc,
                            NULL AS devol_num_doc,
                            'COB' AS source_table
                        FROM saCobroDocReng reng
                        JOIN saCobro cob ON reng.cob_num = cob.cob_num
                        LEFT JOIN saCliente c ON cob.co_cli = c.co_cli
                    ) AS d
                    ${whereSQL}
                    ORDER BY d.fec_emis DESC
                `;

                const resData = await r.query(querySQL);
                return resData.recordset.map(row => {
                    const docType = (row.co_tipo_doc || "").trim().toUpperCase();
                    let docTasaVal = parseFloat(row.doc_tasa) || 0.0;
                    const tasaDocOrig = parseFloat(row.tasa_doc_orig) || 0.0;
                    
                    if (['N/CR', 'NCR', 'COBR'].includes(docType) && tasaDocOrig > 1.0) {
                        docTasaVal = tasaDocOrig;
                    }
                    
                    const tasaBcv = docTasaVal <= 1.0 ? getHistoricalRate(row.fec_emis_date || row.fec_emis) : null;
                    const rowTasa = (docTasaVal > 1.0) ? docTasaVal : (tasaBcv || currentRate || 1.0);
                    const saldo = parseFloat(row.saldo) || 0.0;
                    const total = parseFloat(row.total_neto) || 0.0;

                    const docTipoPagado = (row.doc_tipo_pagado || "").trim().toUpperCase();

                    let isNegative = false;
                    if (row.source_table === 'DOC') {
                        isNegative = ['FACT', 'AJPA', 'AJPM', 'IVAP', 'N/DB', 'NDEB', 'GIRO'].includes(docTipoPagado);
                    } else if (row.source_table === 'COB') {
                        isNegative = ['ADEL', 'AJNA', 'AJNM', 'ISLR', 'IVAN', 'N/CR', 'NCR'].includes(docTipoPagado);
                    }

                    const saldoBs = isNegative ? -saldo : saldo;
                    const saldoUsd = isNegative ? -saldo / rowTasa : saldo / rowTasa;
                    const totalBs = isNegative ? -total : total;
                    const totalUsd = isNegative ? -total / rowTasa : total / rowTasa;

                    const today = new Date();
                    const fecVenc = new Date(row.fec_venc);
                    const diffDays = Math.ceil((today.getTime() - fecVenc.getTime()) / (1000 * 60 * 60 * 24));
                    // Solo los documentos de débito (negativos) se vencen
                    const isVencido = row.source_table === 'DOC' && !isNegative && saldo > 0 && diffDays > 0;

                    const docOrig = (row.doc_orig || "").trim().toUpperCase();
                    const nroOrig = (row.nro_orig || "").trim();
                    const devolTipoDoc = (row.devol_tipo_doc || "").trim();
                    const devolNumDoc = (row.devol_num_doc || "").trim();

                    const finalDocOrig = docOrig === 'DEVO' && devolTipoDoc ? devolTipoDoc : docOrig;
                    const finalNroOrig = docOrig === 'DEVO' && devolNumDoc ? devolNumDoc : nroOrig;

                    return {
                        nro_doc: row.nro_doc,
                        co_tipo_doc: row.co_tipo_doc,
                        co_cli: row.co_cli,
                        cli_des: row.cli_des || 'Cliente Desconocido',
                        fec_emis: row.fec_emis,
                        fec_venc: row.fec_venc,
                        co_mone: (row.co_mone || "").trim().toUpperCase(),
                        tasa: rowTasa,
                        total_original: isNegative ? -total : total,
                        saldo_original: isNegative ? -saldo : saldo,
                        total_usd: parseFloat(totalUsd.toFixed(2)),
                        total_bs: parseFloat(totalBs.toFixed(2)),
                        saldo_usd: parseFloat(saldoUsd.toFixed(2)),
                        saldo_bs: parseFloat(saldoBs.toFixed(2)),
                        co_ven: row.co_ven,
                        dias_vencidos: isVencido ? diffDays : 0,
                        vencido: isVencido,
                        anulado: row.anulado === 1 || row.anulado === true,
                        sede_id: srv.id,
                        sede_nombre: srv.name,
                        nro_orig: finalNroOrig ? finalNroOrig : null,
                        doc_orig: finalDocOrig ? finalDocOrig : null
                    };
                });
            } catch (e) {
                console.error(`[REPORTES/CUENTA-DETALLADA] Error en sede ${srv.id}:`, e.message);
                return [];
            }
        }));

        const combined = [].concat(...allData);

        let totalOutstandingUsd = 0;
        let totalOutstandingBs = 0;
        combined.forEach(doc => {
            if (!doc.anulado) {
                totalOutstandingUsd = parseFloat((totalOutstandingUsd + doc.total_usd).toFixed(2));
                totalOutstandingBs = parseFloat((totalOutstandingBs + doc.total_bs).toFixed(2));
            }
        });

        combined.sort((a, b) => new Date(b.fec_emis) - new Date(a.fec_emis));

        const totalItems = combined.length;

        return res.status(200).json({
            success: true,
            metrics: {
                total_outstanding_usd: parseFloat(totalOutstandingUsd.toFixed(2)),
                total_outstanding_bs: parseFloat(totalOutstandingBs.toFixed(2)),
                doc_count: totalItems
            },
            data: combined,
            total_items: totalItems
        });

    } catch (error) {
        console.error('[REPORTES/CUENTA-DETALLADA GLOBAL ERROR]:', error.message);
        res.status(500).json({ success: false, message: 'Error general al generar reporte de cuenta detallada.', error: error.message });
    }
});

router.post('/cxp/tasa-proveedor', async (req, res) => {
    console.log('============= [REPORTES/CXP/TASA-PROVEEDOR HIT] =============');
    console.log('[REPORTES/CXP/TASA-PROVEEDOR] BODY:', JSON.stringify(req.body));
    try {
        const { co_tipo_doc, nro_doc, tasa, sede_id } = req.body;

        if (!co_tipo_doc || !nro_doc || !sede_id) {
            return res.status(400).json({ success: false, message: 'Faltan parámetros requeridos (co_tipo_doc, nro_doc, sede_id).' });
        }

        const parsedTasa = parseFloat(tasa);
        if (isNaN(parsedTasa) || parsedTasa < 0) {
            return res.status(400).json({ success: false, message: 'La tasa debe ser un número positivo válido.' });
        }

        const pool = await getPool(sede_id, req.sqlAuth);
        const r = pool.request();
        r.input('co_tipo_doc', sql.VarChar, co_tipo_doc.trim().toUpperCase());
        r.input('nro_doc', sql.VarChar, nro_doc.trim());
        
        const now = new Date();
        const offset = now.getTimezoneOffset();
        const localNow = new Date(now.getTime() - (offset * 60 * 1000));
        const todayStr = localNow.toISOString().split('T')[0];

        let querySQL;
        if (parsedTasa > 0) {
            r.input('campo8', sql.VarChar, parsedTasa.toFixed(2));
            r.input('campo7', sql.VarChar, todayStr);
            querySQL = `
                UPDATE saDocumentoCompra
                SET campo8 = @campo8,
                    campo7 = @campo7
                WHERE LTRIM(RTRIM(co_tipo_doc)) = @co_tipo_doc
                  AND LTRIM(RTRIM(nro_doc)) = @nro_doc
            `;
        } else {
            querySQL = `
                UPDATE saDocumentoCompra
                SET campo8 = NULL
                WHERE LTRIM(RTRIM(co_tipo_doc)) = @co_tipo_doc
                  AND LTRIM(RTRIM(nro_doc)) = @nro_doc
            `;
        }

        await r.query(querySQL);

        return res.status(200).json({
            success: true,
            message: 'Tasa de proveedor actualizada correctamente.',
            data: {
                co_tipo_doc,
                nro_doc,
                tasa: parsedTasa > 0 ? parsedTasa.toFixed(2) : null
            }
        });
    } catch (error) {
        console.error('[REPORTES/CXP/TASA-PROVEEDOR ERROR]:', error.message);
        res.status(500).json({ success: false, message: 'Error al actualizar tasa de proveedor.', error: error.message });
    }
});

router.post('/cxp/descuentos', async (req, res) => {
    console.log('============= [REPORTES/CXP/DESCUENTOS HIT] =============');
    console.log('[REPORTES/CXP/DESCUENTOS] BODY:', JSON.stringify(req.body));
    try {
        const { co_tipo_doc, nro_doc, campo1, campo2, campo3, sede_id } = req.body;

        if (!co_tipo_doc || !nro_doc || !sede_id) {
            return res.status(400).json({ success: false, message: 'Faltan parámetros requeridos (co_tipo_doc, nro_doc, sede_id).' });
        }

        const val1 = parseFloat(campo1) || 0.0;
        const val2 = parseFloat(campo2) || 0.0;
        const val3 = parseFloat(campo3) || 0.0;

        if (val1 < 0 || val1 > 100 || val2 < 0 || val2 > 100 || val3 < 0 || val3 > 100) {
            return res.status(400).json({ success: false, message: 'Los descuentos deben estar entre 0 y 100.' });
        }

        const pool = await getPool(sede_id, req.sqlAuth);
        const r = pool.request();
        r.input('co_tipo_doc', sql.VarChar, co_tipo_doc.trim().toUpperCase());
        r.input('nro_doc', sql.VarChar, nro_doc.trim());
        r.input('campo1', sql.VarChar, val1.toFixed(2));
        r.input('campo2', sql.VarChar, val2.toFixed(2));
        r.input('campo3', sql.VarChar, val3.toFixed(2));

        const querySQL = `
            UPDATE saDocumentoCompra
            SET campo1 = @campo1,
                campo2 = @campo2,
                campo3 = @campo3
            WHERE LTRIM(RTRIM(co_tipo_doc)) = @co_tipo_doc
              AND LTRIM(RTRIM(nro_doc)) = @nro_doc
        `;

        await r.query(querySQL);

        return res.status(200).json({
            success: true,
            message: 'Descuentos actualizados correctamente.',
            data: {
                co_tipo_doc,
                nro_doc,
                campo1: val1.toFixed(2),
                campo2: val2.toFixed(2),
                campo3: val3.toFixed(2)
            }
        });
    } catch (error) {
        console.error('[REPORTES/CXP/DESCUENTOS ERROR]:', error.message);
        res.status(500).json({ success: false, message: 'Error al actualizar descuentos.', error: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// GET /api/v1/reportes/cajero-mes — Reporte de ventas de Cajeros por Mes
// ────────────────────────────────────────────────────────────────────────────
router.get('/cajero-mes', async (req, res) => {
    console.log('============= [REPORTES/CAJERO-MES HIT] =============');
    console.log('[REPORTES/CAJERO-MES] QUERY:', JSON.stringify(req.query));
    try {
        const monthParam = req.query.month || new Date().toISOString().substring(0, 7); // format 'YYYY-MM'
        const [yearStr, monthStr] = monthParam.split('-');
        const year = parseInt(yearStr);
        const month = parseInt(monthStr);

        if (isNaN(year) || isNaN(month) || month < 1 || month > 12) {
            return res.status(400).json({ success: false, message: 'Filtro de mes inválido. Formato esperado: YYYY-MM.' });
        }

        const sede = req.query.sede || "";
        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        if (targets.length === 0) {
            return res.status(200).json({ success: true, filter: { month: monthParam, year, month }, data: [] });
        }

        // 1. Fetch sales aggregated by cashier (co_us_in) from target branch company databases
        const branchResults = await Promise.all(targets.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const r = pool.request();
                r.input('year', sql.Int, year);
                r.input('month', sql.Int, month);
                
                const query = `
                    SELECT 
                        RTRIM(f.co_us_in) AS co_us_in,
                        COUNT(f.doc_num) AS total_facturas,
                        SUM(f.total_neto) AS total_neto_bs,
                        SUM(f.total_neto / NULLIF(f.tasa, 0)) AS total_neto_usd
                    FROM saFacturaVenta f
                    WHERE f.anulado = 0
                      AND YEAR(f.fec_emis) = @year
                      AND MONTH(f.fec_emis) = @month
                    GROUP BY f.co_us_in
                `;
                
                const result = await r.query(query);
                return result.recordset.map(row => ({
                    ...row,
                    sede_id: srv.id,
                    sede_nombre: srv.name
                }));
            } catch (err) {
                console.error(`[REPORTES/CAJERO-MES] Error on branch ${srv.name}:`, err.message);
                return [];
            }
        }));

        // Flatten the results
        const rawRows = branchResults.flat();

        // 2. Fetch cashier names from MasterProfitPro database
        const nameMap = {};
        try {
            const masterPool = await getMasterPool();
            const masterRes = await masterPool.request().query(`
                SELECT RTRIM(Cod_Usuario) AS cod_usuario, RTRIM(Desc_Usuario) AS nombre
                FROM MpUsuario
            `);
            masterRes.recordset.forEach(u => {
                nameMap[u.cod_usuario.toUpperCase()] = u.nombre;
            });
        } catch (masterErr) {
            console.warn('[REPORTES/CAJERO-MES] Error fetching user names from Master DB:', masterErr.message);
        }

        // 3. Consolidate results: aggregate by cashier across all target branches
        const cashierMap = {};
        for (const row of rawRows) {
            const code = (row.co_us_in || 'DESCONOCIDO').trim().toUpperCase();
            if (!cashierMap[code]) {
                cashierMap[code] = {
                    co_us_in: code,
                    nombre: nameMap[code] || `Usuario ${code}`,
                    total_facturas: 0,
                    total_neto_bs: 0,
                    total_neto_usd: 0,
                    detalles_sede: []
                };
            }
            const c = cashierMap[code];
            const facturas = Number(row.total_facturas) || 0;
            const netoBs = Number(row.total_neto_bs) || 0;
            const netoUsd = Number(row.total_neto_usd) || 0;

            c.total_facturas += facturas;
            c.total_neto_bs += netoBs;
            c.total_neto_usd += netoUsd;
            c.detalles_sede.push({
                sede_id: row.sede_id,
                sede_nombre: row.sede_nombre,
                total_facturas: facturas,
                total_neto_bs: parseFloat(netoBs.toFixed(2)),
                total_neto_usd: parseFloat(netoUsd.toFixed(2))
            });
        }

        // Clean decimal values and convert to sorted array
        const sortedCashiers = Object.values(cashierMap).map((c) => ({
            ...c,
            total_neto_bs: parseFloat(c.total_neto_bs.toFixed(2)),
            total_neto_usd: parseFloat(c.total_neto_usd.toFixed(2))
        })).sort((a, b) => b.total_facturas - a.total_facturas); // Sort by highest invoice count (documents processed)

        res.status(200).json({
            success: true,
            filter: { month: monthParam, year, month },
            data: sortedCashiers
        });

    } catch (error) {
        console.error('[REPORTES/CAJERO-MES] Error Crítico:', error.message);
        res.status(500).json({ success: false, message: 'Error interno en el reporte de cajero del mes.', error: error.message });
    }
});

// --- REPORT ARTICULOS CON PRECIOS ---
router.get('/articulos-precios', async (req, res) => {
    try {
        const { sede, search, co_lin, co_subl, co_cat } = req.query;
        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        if (targets.length === 0) {
            return res.status(200).json({ success: true, data: [] });
        }

        const srv = targets[0];
        const pool = await getPool(srv.id, req.sqlAuth);
        const r = pool.request();

        let whereClauses = [];
        if (search) {
            const searchFilter = buildArticleSearchFilter(search, {
                columns: ['a.co_art', 'a.art_des', 'a.modelo', 'a.ref', 'l.lin_des', 'sl.subl_des', 'c.cat_des'],
                paramPrefix: 'rpsearch'
            });
            if (searchFilter.clause) {
                bindSearchParams(r, searchFilter.params, sql);
                whereClauses.push(searchFilter.clause);
            }
        }
        if (co_lin && co_lin !== 'all' && co_lin !== 'null') {
            r.input('co_lin', sql.VarChar, co_lin);
            whereClauses.push("a.co_lin = @co_lin");
        }
        if (co_subl && co_subl !== 'all' && co_subl !== 'null') {
            r.input('co_subl', sql.VarChar, co_subl);
            whereClauses.push("a.co_subl = @co_subl");
        }
        if (co_cat && co_cat !== 'all' && co_cat !== 'null') {
            r.input('co_cat', sql.VarChar, co_cat);
            whereClauses.push("a.co_cat = @co_cat");
        }

        const whereSQL = whereClauses.length > 0 ? whereClauses.join(" AND ") : "1=1";

        const querySQL = `
            SELECT 
                RTRIM(a.co_art) AS co_art, 
                RTRIM(a.art_des) AS art_des,
                RTRIM(ISNULL(a.modelo, '')) AS modelo,
                a.anulado,
                RTRIM(a.co_lin) AS co_lin,
                RTRIM(l.lin_des) AS des_lin,
                RTRIM(a.co_subl) AS co_subl,
                RTRIM(sl.subl_des) AS des_subl,
                RTRIM(a.co_cat) AS co_cat,
                RTRIM(c.cat_des) AS des_cat,
                ISNULL(p1.monto, 0) AS precio1, 
                ISNULL(m1.monto_min, 0) AS margen1, 
                ISNULL(p2.monto, 0) AS precio2, 
                ISNULL(m2.monto_min, 0) AS margen2, 
                ISNULL(
                    COALESCE(fact.cost_unit_om, 
                        ROUND(CASE WHEN p2.monto > 0 AND m2.monto_max > 0 THEN (p2.monto / (1 + (m2.monto_max / 100))) ELSE 0 END, 2)
                    ), 
                    0
                ) AS costo,
                ISNULL(
                    (
                        SELECT SUM(CASE WHEN RTRIM(s.tipo)='ACT' THEN s.stock ELSE 0 END) -
                               SUM(CASE WHEN RTRIM(s.tipo)='COM' THEN s.stock ELSE 0 END)
                        FROM saStockAlmacen s
                        WHERE s.co_art = a.co_art
                    ),
                    0
                ) AS stock_global
            FROM saArticulo a
            LEFT JOIN saLineaArticulo l ON a.co_lin = l.co_lin
            LEFT JOIN saSubLinea sl ON a.co_subl = sl.co_subl AND a.co_lin = sl.co_lin
            LEFT JOIN saCatArticulo c ON a.co_cat = c.co_cat
            OUTER APPLY (
                SELECT TOP 1 monto FROM saArtPrecio 
                WHERE co_art = a.co_art AND (LTRIM(RTRIM(co_precio)) = '01' OR LTRIM(RTRIM(co_precio)) = '1')
                AND Inactivo = 0 AND GETDATE() >= desde AND (hasta IS NULL OR GETDATE() <= hasta)
                ORDER BY desde DESC
            ) p1
            OUTER APPLY (
                SELECT TOP 1 monto_min FROM saArtMargen 
                WHERE co_art = a.co_art AND (LTRIM(RTRIM(co_precio)) = '01' OR LTRIM(RTRIM(co_precio)) = '1')
            ) m1
            OUTER APPLY (
                SELECT TOP 1 monto FROM saArtPrecio 
                WHERE co_art = a.co_art AND (LTRIM(RTRIM(co_precio)) = '02' OR LTRIM(RTRIM(co_precio)) = '2')
                AND Inactivo = 0 AND GETDATE() >= desde AND (hasta IS NULL OR GETDATE() <= hasta)
                ORDER BY desde DESC
            ) p2
            OUTER APPLY (
                SELECT TOP 1 monto_min, monto_max FROM saArtMargen 
                WHERE co_art = a.co_art AND (LTRIM(RTRIM(co_precio)) = '02' OR LTRIM(RTRIM(co_precio)) = '2')
            ) m2
            OUTER APPLY (
                SELECT TOP 1 
                    CASE 
                        WHEN RTRIM(n.co_mone) = 'BS' THEN (r.cost_unit / NULLIF((SELECT TOP 1 tasa_v FROM saTasa WHERE (co_mone LIKE 'US%') AND CONVERT(VARCHAR(10), fecha, 120) <= CONVERT(VARCHAR(10), n.fec_emis, 120) ORDER BY fecha DESC), 0)) 
                        ELSE r.cost_unit_om 
                    END AS cost_unit_om
                FROM saFacturaCompraReng r INNER JOIN saFacturaCompra n ON r.doc_num = n.doc_num
                WHERE r.co_art = a.co_art AND n.anulado = 0
                ORDER BY n.fec_emis DESC
            ) fact
            WHERE ${whereSQL}
            ORDER BY a.co_art ASC
        `;

        const resData = await r.query(querySQL);
        return res.status(200).json({
            success: true,
            data: resData.recordset
        });
    } catch (error) {
        console.error('[REPORTES/ARTICULOS-PRECIOS ERROR]:', error.message);
        res.status(500).json({ success: false, message: 'Error al consultar Artículos con Precios.', error: error.message });
    }
});

// --- REPORT STOCK DE ARTICULOS POR ALMACEN Y SEDE ---
router.get('/articulos-stock', async (req, res) => {
    try {
        const { sede, search, co_lin, co_subl, co_cat, co_alma, estatus, stock_status } = req.query;
        const servers = getServers();
        const targets = sede && sede !== 'all' && sede !== 'Todas' ? servers.filter(s => s.id === sede) : servers;

        if (targets.length === 0) {
            return res.status(200).json({ success: true, count: 0, data: [] });
        }

        const allBranchesData = await Promise.all(targets.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const r = pool.request();

                let whereClauses = [];
                if (search) {
                    const searchFilter = buildArticleSearchFilter(search, {
                        columns: ['a.co_art', 'a.art_des', 'a.modelo', 'a.ref', 'l.lin_des', 'sl.subl_des', 'c.cat_des'],
                        paramPrefix: 'rssearch'
                    });
                    if (searchFilter.clause) {
                        bindSearchParams(r, searchFilter.params, sql);
                        whereClauses.push(searchFilter.clause);
                    }
                }
                if (co_lin && co_lin !== 'all' && co_lin !== 'null') {
                    r.input('co_lin', sql.VarChar, co_lin);
                    whereClauses.push("a.co_lin = @co_lin");
                }
                if (co_subl && co_subl !== 'all' && co_subl !== 'null') {
                    r.input('co_subl', sql.VarChar, co_subl);
                    whereClauses.push("a.co_subl = @co_subl");
                }
                if (co_cat && co_cat !== 'all' && co_cat !== 'null') {
                    r.input('co_cat', sql.VarChar, co_cat);
                    whereClauses.push("a.co_cat = @co_cat");
                }
                if (estatus === 'active') {
                    whereClauses.push("a.anulado = 0");
                } else if (estatus === 'inactive') {
                    whereClauses.push("a.anulado = 1");
                }

                const whereSQL = whereClauses.length > 0 ? whereClauses.join(" AND ") : "1=1";

                let almaFilterSQL = "";
                if (co_alma && co_alma !== 'all' && co_alma !== 'null') {
                    r.input('co_alma', sql.VarChar, co_alma);
                    almaFilterSQL = " AND s.co_alma = @co_alma ";
                }

                const querySQL = `
                    SELECT 
                        RTRIM(a.co_art) AS co_art, 
                        RTRIM(a.art_des) AS art_des,
                        RTRIM(ISNULL(a.modelo, '')) AS modelo,
                        a.anulado,
                        RTRIM(a.co_lin) AS co_lin,
                        RTRIM(l.lin_des) AS des_lin,
                        RTRIM(a.co_subl) AS co_subl,
                        RTRIM(sl.subl_des) AS des_subl,
                        RTRIM(a.co_cat) AS co_cat,
                        RTRIM(c.cat_des) AS des_cat,
                        RTRIM(ISNULL(s.co_alma, '')) AS co_alma,
                        RTRIM(ISNULL(alm.des_alma, '')) AS des_alma,
                        SUM(ISNULL(CASE WHEN RTRIM(s.tipo)='ACT' THEN s.stock ELSE 0 END, 0)) AS stock_act,
                        SUM(ISNULL(CASE WHEN RTRIM(s.tipo)='COM' THEN s.stock ELSE 0 END, 0)) AS stock_com,
                        (SUM(ISNULL(CASE WHEN RTRIM(s.tipo)='ACT' THEN s.stock ELSE 0 END, 0)) -
                         SUM(ISNULL(CASE WHEN RTRIM(s.tipo)='COM' THEN s.stock ELSE 0 END, 0))) AS stock_disp
                    FROM saArticulo a
                    LEFT JOIN saLineaArticulo l ON a.co_lin = l.co_lin
                    LEFT JOIN saSubLinea sl ON a.co_subl = sl.co_subl AND a.co_lin = sl.co_lin
                    LEFT JOIN saCatArticulo c ON a.co_cat = c.co_cat
                    LEFT JOIN saStockAlmacen s ON a.co_art = s.co_art ${almaFilterSQL}
                    LEFT JOIN saAlmacen alm ON s.co_alma = alm.co_alma
                    WHERE ${whereSQL}
                    GROUP BY 
                        a.co_art, a.art_des, a.modelo, a.anulado, 
                        a.co_lin, l.lin_des, a.co_subl, sl.subl_des, 
                        a.co_cat, c.cat_des, s.co_alma, alm.des_alma
                    ORDER BY a.co_art ASC, s.co_alma ASC
                `;

                const resData = await r.query(querySQL);
                
                const artMap = new Map();
                for (const row of resData.recordset) {
                    if (!artMap.has(row.co_art)) {
                        artMap.set(row.co_art, {
                            co_art: row.co_art,
                            art_des: row.art_des,
                            modelo: row.modelo,
                            anulado: Boolean(row.anulado),
                            co_lin: row.co_lin,
                            des_lin: row.des_lin,
                            co_subl: row.co_subl,
                            des_subl: row.des_subl,
                            co_cat: row.co_cat,
                            des_cat: row.des_cat,
                            sede_id: srv.id,
                            sede_nombre: srv.name,
                            stock_total_act: 0,
                            stock_total_com: 0,
                            stock_total: 0,
                            almacenes: []
                        });
                    }

                    const art = artMap.get(row.co_art);
                    if (row.co_alma) {
                        const act = Number(row.stock_act) || 0;
                        const com = Number(row.stock_com) || 0;
                        const disp = Number(row.stock_disp) || 0;
                        art.almacenes.push({
                            co_alma: row.co_alma,
                            des_alma: row.des_alma || row.co_alma,
                            sede_id: srv.id,
                            sede_nombre: srv.name,
                            stock_act: act,
                            stock_com: com,
                            stock_disp: disp
                        });
                        art.stock_total_act += act;
                        art.stock_total_com += com;
                        art.stock_total += disp;
                    }
                }

                return Array.from(artMap.values());
            } catch (err) {
                console.error(`[REPORTES/ARTICULOS-STOCK] Error en sede ${srv.name}:`, err.message);
                return [];
            }
        }));

        // Consolidación global de artículos entre todas las sedes consultadas
        const masterArtMap = new Map();
        for (const srvList of allBranchesData) {
            for (const art of srvList) {
                if (!masterArtMap.has(art.co_art)) {
                    masterArtMap.set(art.co_art, {
                        co_art: art.co_art,
                        art_des: art.art_des,
                        modelo: art.modelo,
                        anulado: art.anulado,
                        co_lin: art.co_lin,
                        des_lin: art.des_lin,
                        co_subl: art.co_subl,
                        des_subl: art.des_subl,
                        co_cat: art.co_cat,
                        des_cat: art.des_cat,
                        sede_id: art.sede_id,
                        sede_nombre: art.sede_nombre,
                        sedes: {},
                        almacenes: [],
                        stock_total_act: 0,
                        stock_total_com: 0,
                        stock_total: 0
                    });
                }

                const masterArt = masterArtMap.get(art.co_art);
                masterArt.sedes[art.sede_nombre] = {
                    sede_id: art.sede_id,
                    sede_nombre: art.sede_nombre,
                    stock_act: art.stock_total_act,
                    stock_com: art.stock_total_com,
                    stock_disp: art.stock_total
                };
                masterArt.stock_total_act += art.stock_total_act;
                masterArt.stock_total_com += art.stock_total_com;
                masterArt.stock_total += art.stock_total;

                for (const alm of (art.almacenes || [])) {
                    masterArt.almacenes.push({
                        ...alm,
                        sede_id: art.sede_id,
                        sede_nombre: art.sede_nombre
                    });
                }
            }
        }

        let consolidated = Array.from(masterArtMap.values());

        if (stock_status === 'with') {
            consolidated = consolidated.filter(item => item.stock_total > 0);
        } else if (stock_status === 'without') {
            consolidated = consolidated.filter(item => item.stock_total <= 0);
        }

        return res.status(200).json({
            success: true,
            count: consolidated.length,
            data: consolidated
        });
    } catch (error) {
        console.error('[REPORTES/ARTICULOS-STOCK ERROR]:', error.message);
        res.status(500).json({ success: false, message: 'Error al consultar Stock de Artículos.', error: error.message });
    }
});

// --- REPORT CANTIDAD REAL VENDIDA POR ARTICULO ---
router.get('/articulos-ventas', async (req, res) => {
    try {
        const { sede, search, co_lin, co_subl, co_cat, fecha_desde, fecha_hasta } = req.query;
        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        if (targets.length === 0) {
            return res.status(200).json({ success: true, data: [] });
        }

        const srv = targets[0];
        const pool = await getPool(srv.id, req.sqlAuth);
        const r = pool.request();

        // Rango de fechas por defecto: mes en curso
        const today = new Date();
        const defaultDesde = new Date(today.getFullYear(), today.getMonth(), 1).toISOString().split('T')[0];
        const defaultHasta = today.toISOString().split('T')[0];

        const fDesde = fecha_desde || defaultDesde;
        let fHasta = fecha_hasta || defaultHasta;
        if (!fHasta.includes(':')) {
            fHasta = `${fHasta} 23:59:59`;
        }

        r.input('fecha_desde', sql.SmallDateTime, fDesde);
        r.input('fecha_hasta', sql.SmallDateTime, fHasta);

        let whereClauses = [];
        if (search) {
            const searchFilter = buildArticleSearchFilter(search, {
                columns: ['a.co_art', 'a.art_des', 'a.modelo', 'a.ref', 'l.lin_des', 'subl.subl_des', 'c.cat_des'],
                paramPrefix: 'rvsearch'
            });
            if (searchFilter.clause) {
                bindSearchParams(r, searchFilter.params, sql);
                whereClauses.push(searchFilter.clause);
            }
        }
        if (co_lin && co_lin !== 'all' && co_lin !== 'null') {
            r.input('co_lin', sql.VarChar, co_lin);
            whereClauses.push("a.co_lin = @co_lin");
        }
        if (co_subl && co_subl !== 'all' && co_subl !== 'null') {
            r.input('co_subl', sql.VarChar, co_subl);
            whereClauses.push("a.co_subl = @co_subl");
        }
        if (co_cat && co_cat !== 'all' && co_cat !== 'null') {
            r.input('co_cat', sql.VarChar, co_cat);
            whereClauses.push("a.co_cat = @co_cat");
        }

        const whereSQL = whereClauses.length > 0 ? whereClauses.join(" AND ") : "1=1";

        const querySQL = `
            SELECT 
                RTRIM(a.co_art) AS co_art, 
                RTRIM(a.art_des) AS art_des,
                RTRIM(ISNULL(a.modelo, '')) AS modelo,
                RTRIM(ISNULL(a.ref, '')) AS referencia,
                RTRIM(ISNULL(a.co_lin, '')) AS co_lin,
                RTRIM(ISNULL(l.lin_des, '')) AS des_lin,
                RTRIM(ISNULL(a.co_subl, '')) AS co_subl,
                RTRIM(ISNULL(subl.subl_des, '')) AS des_subl,
                RTRIM(ISNULL(a.co_cat, '')) AS co_cat,
                RTRIM(ISNULL(c.cat_des, '')) AS des_cat,
                a.anulado,
                ISNULL(sales.qty, 0) AS cant_facturada,
                ISNULL(devs.qty, 0) AS cant_devuelta,
                (ISNULL(sales.qty, 0) - ISNULL(devs.qty, 0)) AS cant_real_vendida,
                ISNULL(sales.doc_count, 0) AS docs_facturados,
                ISNULL(devs.doc_count, 0) AS docs_devueltos,
                (ISNULL(sales.doc_count, 0) - ISNULL(devs.doc_count, 0)) AS docs_exitosos
            FROM saArticulo a
            LEFT JOIN saLineaArticulo l ON a.co_lin = l.co_lin
            LEFT JOIN saSubLinea subl ON a.co_subl = subl.co_subl
            LEFT JOIN saCatArticulo c ON a.co_cat = c.co_cat
            OUTER APPLY (
                SELECT 
                    SUM(r.total_art) AS qty,
                    COUNT(DISTINCT f.doc_num) AS doc_count
                FROM saFacturaVentaReng r
                INNER JOIN saFacturaVenta f ON r.doc_num = f.doc_num
                WHERE r.co_art = a.co_art
                  AND f.anulado = 0
                  AND f.fec_emis >= @fecha_desde
                  AND f.fec_emis <= @fecha_hasta
            ) sales
            OUTER APPLY (
                SELECT 
                    SUM(d.total_art) AS qty,
                    COUNT(DISTINCT c.doc_num) AS doc_count
                FROM saDevolucionClienteReng d
                INNER JOIN saDevolucionCliente c ON d.doc_num = c.doc_num
                WHERE d.co_art = a.co_art
                  AND c.anulado = 0
                  AND c.fec_emis >= @fecha_desde
                  AND c.fec_emis <= @fecha_hasta
            ) devs
            WHERE ${whereSQL} AND (sales.qty > 0 OR devs.qty > 0)
            ORDER BY a.co_art ASC
        `;

        const resData = await r.query(querySQL);
        return res.status(200).json({
            success: true,
            data: resData.recordset
        });
    } catch (error) {
        console.error('[REPORTES/ARTICULOS-VENTAS ERROR]:', error.message);
        res.status(500).json({ success: false, message: 'Error al consultar Cantidad Real Vendida por Artículo.', error: error.message });
    }
});

router.get('/resumen-cobros', async (req, res) => {
    try {
        const { sede, fecha, fecha_desde, fecha_hasta, criterio, cajeros } = req.query;
        const servers = getServers();
        const targets = sede ? servers.filter(s => s.id === sede) : servers;

        if (targets.length === 0) {
            return res.status(200).json({ success: true, data: [], tasa_dia: 1 });
        }

        const srv = targets[0];
        const pool = await getPool(srv.id, req.sqlAuth);
        const r = pool.request();

        const today = new Date().toISOString().split('T')[0];
        let fDesde = (fecha_desde || fecha || today).toString().trim().slice(0, 10);
        let fHasta = (fecha_hasta || fecha || fDesde).toString().trim().slice(0, 10);
        if (fDesde > fHasta) {
            const tmp = fDesde;
            fDesde = fHasta;
            fHasta = tmp;
        }

        // Límites locales sargables [dt_desde, dt_hasta_excl) para usar índices sin CAST(... AS DATE)
        const [y1, m1, d1] = fDesde.split('-').map(Number);
        const [y2, m2, d2] = fHasta.split('-').map(Number);
        const dtDesde = new Date(y1, m1 - 1, d1, 0, 0, 0, 0);
        const dtHastaExcl = new Date(y2, m2 - 1, d2 + 1, 0, 0, 0, 0);

        // Obtener tasa y catálogos livianos en paralelo (evita JOINs/OUTER APPLY pesados sobre movimientos)
        const rTasa = pool.request();
        rTasa.input('fecha', sql.SmallDateTime, `${fHasta} 23:59:59`);

        const [qTasa, qCuentas, qBancos, qTarjetas] = await Promise.all([
            rTasa.query(`
                SELECT TOP 1 tasa_v
                FROM saTasa
                WHERE fecha <= @fecha
                ORDER BY fecha DESC
            `),
            pool.request().query(`
                SELECT RTRIM(cod_cta) AS cod_cta, RTRIM(ISNULL(co_ban, '')) AS co_ban, RTRIM(ISNULL(num_cta, '')) AS num_cta, RTRIM(ISNULL(co_mone, '')) AS co_mone
                FROM saCuentaBancaria
            `),
            pool.request().query(`
                SELECT RTRIM(co_ban) AS co_ban, RTRIM(ISNULL(des_ban, '')) AS des_ban
                FROM saBanco
            `),
            pool.request().query(`
                SELECT RTRIM(co_tar) AS co_tar, RTRIM(ISNULL(des_tar, '')) AS des_tar
                FROM saTarjetaCredito
            `)
        ]);

        const tasaDia = (qTasa.recordset && qTasa.recordset.length > 0 && Number(qTasa.recordset[0].tasa_v) > 0)
            ? Number(qTasa.recordset[0].tasa_v)
            : 1;

        r.input('dt_desde', sql.DateTime, dtDesde);
        r.input('dt_hasta_excl', sql.DateTime, dtHastaExcl);
        r.input('tasa_fallback', sql.Decimal(18, 6), tasaDia);

        // Criterio de filtro: 'fe_us_in' (default) | 'fe_us_mo' | 'fecha'
        const crit = (criterio || 'fe_us_in').trim().toLowerCase();
        let dateColumn = 'c.fe_us_in';
        let userColumn = 'c.co_us_in';

        if (crit === 'fe_us_mo' || crit === 'modificacion') {
            dateColumn = "ISNULL(c.fe_us_mo, c.fe_us_in)";
            userColumn = "ISNULL(NULLIF(c.co_us_mo, ''), c.co_us_in)";
        } else if (crit === 'fecha' || crit === 'emision') {
            dateColumn = 'c.fecha';
            userColumn = 'c.co_us_in';
        } else {
            dateColumn = 'c.fe_us_in';
            userColumn = 'c.co_us_in';
        }

        const cashierList = typeof cajeros === 'string'
            ? cajeros.split(',').map(c => c.trim().toUpperCase()).filter(Boolean)
            : [];
        let cashierFilterSql = '';
        if (cashierList.length > 0) {
            const placeholders = cashierList.map((code, idx) => {
                const paramName = `caj_${idx}`;
                r.input(paramName, sql.VarChar, code);
                return `@${paramName}`;
            });
            cashierFilterSql = `AND UPPER(RTRIM(${userColumn})) IN (${placeholders.join(', ')})`;
        }

        const detailExpr = `
            CASE 
                WHEN RTRIM(r.forma_pag) IN ('DP', 'TP', 'CH') THEN RTRIM(ISNULL(r.cod_cta, ''))
                WHEN RTRIM(r.forma_pag) = 'EF' THEN RTRIM(ISNULL(r.cod_caja, ''))
                WHEN RTRIM(r.forma_pag) = 'TJ' THEN RTRIM(ISNULL(r.co_tar, ''))
                ELSE RTRIM(ISNULL(r.cod_cta, ''))
            END`;

        const querySQL = `
            SELECT 
                RTRIM(${userColumn}) AS usuario, 
                RTRIM(r.forma_pag) AS forma_pag, 
                ${detailExpr} AS detalle,
                RTRIM(ISNULL(r.co_ban, '')) AS co_ban_row,
                COUNT(*) AS operaciones,
                SUM(r.mont_doc) AS total_bs,
                SUM(
                    CASE
                        WHEN ISNULL(c.tasa, 0) > 0 THEN r.mont_doc / c.tasa
                        ELSE r.mont_doc / @tasa_fallback
                    END
                ) AS total_usd
            FROM saCobroTPReng r
            INNER JOIN saCobro c ON r.cob_num = c.cob_num
            WHERE ISNULL(c.anulado, 0) = 0
              AND ${dateColumn} >= @dt_desde
              AND ${dateColumn} < @dt_hasta_excl
              ${cashierFilterSql}
            GROUP BY 
                RTRIM(${userColumn}), 
                RTRIM(r.forma_pag), 
                ${detailExpr},
                RTRIM(ISNULL(r.co_ban, ''))
        `;

        const resData = await r.query(querySQL);

        const bancosMap = new Map();
        const bancosList = [];
        for (const b of qBancos.recordset || []) {
            const code = (b.co_ban || '').trim();
            const name = (b.des_ban || '').trim();
            if (!code) continue;
            bancosMap.set(code, name);
            bancosList.push({ co_ban: code, des_ban: name, upper: name.toUpperCase() });
        }

        const cuentasMap = new Map();
        for (const c of qCuentas.recordset || []) {
            const codCta = (c.cod_cta || '').trim();
            if (!codCta) continue;
            cuentasMap.set(codCta, {
                co_ban: (c.co_ban || '').trim(),
                num_cta: (c.num_cta || '').trim(),
                co_mone: (c.co_mone || '').trim()
            });
        }

        const tarjetasMap = new Map();
        for (const t of qTarjetas.recordset || []) {
            const coTar = (t.co_tar || '').trim();
            if (!coTar) continue;
            tarjetasMap.set(coTar, (t.des_tar || '').trim());
        }

        const bankKeywords = ['BANESCO', 'MERCANTIL', 'VENEZUELA', 'PROVINCIAL', 'CARIBE', 'TESORO', 'BANPLUS', 'BINANCE', 'ZELLE'];
        const matchBankByDescription = (desc) => {
            const upper = (desc || '').toUpperCase();
            if (!upper) return null;
            for (const kw of bankKeywords) {
                if (upper.includes(kw)) {
                    const hit = bancosList.find(b => b.upper.includes(kw));
                    if (hit) return hit;
                }
            }
            return null;
        };

        const mergedRowsMap = new Map();
        for (const row of resData.recordset || []) {
            const usuario = (row.usuario || '').trim();
            const formaPag = (row.forma_pag || '').trim().toUpperCase();
            const detalle = (row.detalle || '').trim();
            const coBanRow = (row.co_ban_row || '').trim();

            let bancoCodigo = '';
            let bancoNombre = '';
            let cuentaDesc = '';
            let cuentaMoneda = '';

            if (formaPag !== 'EF') {
                if (formaPag === 'TJ') {
                    const desTar = tarjetasMap.get(detalle) || '';
                    const cbTar = cuentasMap.get(detalle);
                    if (cbTar && cbTar.co_ban) {
                        bancoCodigo = cbTar.co_ban;
                        bancoNombre = bancosMap.get(cbTar.co_ban) || desTar || cbTar.co_ban;
                        cuentaMoneda = cbTar.co_mone || 'BS';
                    } else {
                        const matched = matchBankByDescription(desTar);
                        if (matched) {
                            bancoCodigo = matched.co_ban;
                            bancoNombre = matched.des_ban;
                        } else if (coBanRow && bancosMap.has(coBanRow)) {
                            bancoCodigo = coBanRow;
                            bancoNombre = bancosMap.get(coBanRow);
                        } else {
                            bancoCodigo = detalle;
                            bancoNombre = desTar || detalle || 'SIN BANCO';
                        }
                        cuentaMoneda = cbTar?.co_mone || 'BS';
                    }
                    cuentaDesc = desTar || detalle;
                } else {
                    const cb = cuentasMap.get(detalle);
                    if (cb) {
                        bancoCodigo = cb.co_ban;
                        bancoNombre = bancosMap.get(cb.co_ban) || cb.co_ban || detalle || 'SIN BANCO';
                        cuentaDesc = cb.num_cta || '';
                        cuentaMoneda = cb.co_mone || 'BS';
                    } else if (coBanRow) {
                        bancoCodigo = coBanRow;
                        bancoNombre = bancosMap.get(coBanRow) || coBanRow;
                        cuentaMoneda = 'BS';
                    } else {
                        bancoCodigo = '';
                        bancoNombre = detalle || 'SIN BANCO';
                        cuentaMoneda = 'BS';
                    }
                }
            }

            const mergeKey = `${usuario}|${formaPag}|${detalle}|${bancoCodigo}|${bancoNombre}|${cuentaMoneda}`;
            const prev = mergedRowsMap.get(mergeKey);
            const ops = Number(row.operaciones || 0);
            const totalBs = Number(row.total_bs || 0);
            const totalUsd = Number(row.total_usd || 0);

            if (prev) {
                prev.operaciones += ops;
                prev.total_bs += totalBs;
                prev.total_usd += totalUsd;
            } else {
                mergedRowsMap.set(mergeKey, {
                    usuario,
                    forma_pag: formaPag,
                    detalle,
                    banco_codigo: bancoCodigo,
                    banco_nombre: bancoNombre,
                    cuenta_desc: cuentaDesc,
                    cuenta_moneda: cuentaMoneda,
                    operaciones: ops,
                    total_bs: totalBs,
                    total_usd: totalUsd
                });
            }
        }

        const rows = Array.from(mergedRowsMap.values())
            .map(item => ({
                ...item,
                total_bs: Number(item.total_bs.toFixed(2)),
                total_usd: Number(item.total_usd.toFixed(2))
            }))
            .sort((a, b) =>
                a.banco_nombre.localeCompare(b.banco_nombre) ||
                a.usuario.localeCompare(b.usuario) ||
                a.forma_pag.localeCompare(b.forma_pag) ||
                a.detalle.localeCompare(b.detalle)
            );

        return res.status(200).json({
            success: true,
            tasa_dia: tasaDia,
            fecha_desde: fDesde,
            fecha_hasta: fHasta,
            criterio: crit,
            data: rows
        });
    } catch (error) {
        console.error('[REPORTES/RESUMEN-COBROS ERROR]:', error.message);
        res.status(500).json({ success: false, message: 'Error al consultar Resumen de Cobros.', error: error.message });
    }
});

router.use('/libro-ventas', require('./libro_ventas'));

module.exports = router;
