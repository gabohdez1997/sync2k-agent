const express = require('express');
const router = express.Router();
const { sql, getPool, getServers } = require('../db');
const { padProfit } = require('../helpers/multiSede');
const { buildArticleSearchFilter, bindSearchParams, sortBySearchRelevance } = require('../helpers/articleSearch');

async function resolvePool(req) {
    const servers = getServers();
    const requested = req.query?.sede || req.query?.branch_id || req.headers['x-branch-id'];
    let srv = null;
    if (requested && requested !== 'all' && requested !== 'Todas') {
        srv = servers.find(s => s.id === requested || s.name === requested);
    }
    const targetId = srv ? srv.id : (requested && requested !== 'all' ? requested : servers[0]?.id);
    if (!targetId) {
        throw new Error('No hay sede disponible para consultar inventario físico.');
    }
    return getPool(targetId, req.sqlAuth);
}

// ────────────────────────────────────────────────────────────────────────────
// GET /api/v1/inventario-fisico/snapshot?sede=...&co_alma=...
// Foto congelada masiva (+8,000 artículos) separando ACT y DES para conciliación
// ────────────────────────────────────────────────────────────────────────────
router.get('/snapshot', async (req, res) => {
    const coAlma = String(req.query?.co_alma || '').trim();
    if (!coAlma) {
        return res.status(400).json({
            success: false,
            message: 'El código de almacén (co_alma) es requerido para tomar la foto de inventario.'
        });
    }

    try {
        const pool = await resolvePool(req);
        const request = pool.request();
        request.input('co_alma', sql.Char(6), padProfit(coAlma, 6));

        const result = await request.query(`
            SELECT
                RTRIM(a.co_art) AS co_art,
                RTRIM(ISNULL(a.art_des, a.co_art)) AS art_des,
                RTRIM(ISNULL(a.modelo, '')) AS modelo,
                RTRIM(ISNULL(a.ref, '')) AS ref,
                RTRIM(ISNULL(aun.co_uni, 'UND')) AS co_uni,
                RTRIM(ISNULL(un.des_uni, ISNULL(aun.co_uni, 'UND'))) AS des_uni,
                RTRIM(ISNULL(a.co_lin, '')) AS co_lin,
                RTRIM(ISNULL(l.lin_des, '')) AS lin_des,
                RTRIM(ISNULL(a.co_cat, '')) AS co_cat,
                RTRIM(ISNULL(c.cat_des, '')) AS cat_des,
                RTRIM(ISNULL(a.campo7, '')) AS campo7,
                ISNULL(stk.stock_act, 0) AS stock_act,
                ISNULL(stk.stock_des, 0) AS stock_des,
                RTRIM(ISNULL(au.co_ubicacion, '')) AS co_ubicacion,
                RTRIM(ISNULL(au.co_ubicacion2, '')) AS co_ubicacion2,
                RTRIM(ISNULL(au.co_ubicacion3, '')) AS co_ubicacion3
            FROM saArticulo a
            LEFT JOIN (
                SELECT
                    LTRIM(RTRIM(co_art)) AS co_art_clean,
                    SUM(CASE WHEN LTRIM(RTRIM(tipo)) = 'ACT' THEN ISNULL(stock, 0) ELSE 0 END) AS stock_act,
                    SUM(CASE WHEN LTRIM(RTRIM(tipo)) = 'DES' THEN ISNULL(stock, 0) ELSE 0 END) AS stock_des
                FROM saStockAlmacen
                WHERE LTRIM(RTRIM(co_alma)) = LTRIM(RTRIM(@co_alma))
                GROUP BY LTRIM(RTRIM(co_art))
            ) stk ON LTRIM(RTRIM(a.co_art)) = stk.co_art_clean
            LEFT JOIN (
                SELECT
                    LTRIM(RTRIM(co_art)) AS co_art_clean,
                    co_ubicacion,
                    co_ubicacion2,
                    co_ubicacion3,
                    ROW_NUMBER() OVER(PARTITION BY LTRIM(RTRIM(co_art)) ORDER BY co_alma ASC) AS rn
                FROM saArtUbicacion
                WHERE LTRIM(RTRIM(co_alma)) = LTRIM(RTRIM(@co_alma))
            ) au ON LTRIM(RTRIM(a.co_art)) = au.co_art_clean AND au.rn = 1
            LEFT JOIN (
                SELECT
                    LTRIM(RTRIM(co_art)) AS co_art_clean,
                    co_uni,
                    ROW_NUMBER() OVER(PARTITION BY LTRIM(RTRIM(co_art)) ORDER BY uni_principal DESC) AS rn
                FROM saArtUnidad
            ) aun ON LTRIM(RTRIM(a.co_art)) = aun.co_art_clean AND aun.rn = 1
            LEFT JOIN saUnidad un ON LTRIM(RTRIM(aun.co_uni)) = LTRIM(RTRIM(un.co_uni))
            LEFT JOIN saLineaArticulo l ON a.co_lin = l.co_lin
            LEFT JOIN saCatArticulo c ON a.co_cat = c.co_cat
            WHERE ISNULL(a.anulado, 0) = 0
            ORDER BY a.co_art ASC
        `);

        const rows = result.recordset || [];
        return res.status(200).json({
            success: true,
            co_alma: coAlma,
            count: rows.length,
            taken_at: new Date().toISOString(),
            data: rows
        });
    } catch (error) {
        console.error('❌ [INVENTARIO FISICO SNAPSHOT ERROR]:', error.message);
        return res.status(500).json({
            success: false,
            message: error.message || 'Error al obtener la foto del inventario en Profit Plus.'
        });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// GET /api/v1/inventario-fisico/articulo-ciego?sede=...&co_alma=...&search=...
// Búsqueda para contadores SIN retornar NINGÚN campo de stock ni existencia
// ────────────────────────────────────────────────────────────────────────────
router.get('/articulo-ciego', async (req, res) => {
    const search = String(req.query?.search || '').trim();
    const coAlma = String(req.query?.co_alma || '').trim();
    const limit = Math.min(50, Math.max(1, parseInt(String(req.query?.limit || '24'), 10) || 24));

    if (!search) {
        return res.status(200).json({ success: true, count: 0, data: [] });
    }

    try {
        const pool = await resolvePool(req);
        const r = pool.request();
        r.input('exact_q', sql.VarChar(120), search);
        r.input('limit_val', sql.Int, limit);
        if (coAlma) {
            r.input('co_alma', sql.Char(6), padProfit(coAlma, 6));
        }

        const filter = buildArticleSearchFilter(search, {
            columns: ['a.co_art', 'a.art_des', 'a.modelo', 'a.ref', 'l.lin_des', 'c.cat_des'],
            paramPrefix: 'blind'
        });

        let whereClause = `ISNULL(a.anulado, 0) = 0`;
        if (filter && filter.clause) {
            whereClause += ` AND (${filter.clause} OR LTRIM(RTRIM(a.co_art)) = LTRIM(RTRIM(@exact_q)) OR LTRIM(RTRIM(a.ref)) = LTRIM(RTRIM(@exact_q)))`;
            bindSearchParams(r, filter.params, sql);
        } else {
            whereClause += ` AND (LTRIM(RTRIM(a.co_art)) LIKE '%' + @exact_q + '%' OR LTRIM(RTRIM(a.art_des)) LIKE '%' + @exact_q + '%' OR LTRIM(RTRIM(a.ref)) LIKE '%' + @exact_q + '%')`;
        }

        const result = await r.query(`
            SELECT TOP (@limit_val)
                RTRIM(a.co_art) AS co_art,
                RTRIM(ISNULL(a.art_des, a.co_art)) AS art_des,
                RTRIM(ISNULL(a.modelo, '')) AS modelo,
                RTRIM(ISNULL(a.ref, '')) AS ref,
                RTRIM(ISNULL(aun.co_uni, 'UND')) AS co_uni,
                RTRIM(ISNULL(un.des_uni, ISNULL(aun.co_uni, 'UND'))) AS des_uni,
                RTRIM(ISNULL(a.co_lin, '')) AS co_lin,
                RTRIM(ISNULL(l.lin_des, '')) AS lin_des,
                RTRIM(ISNULL(a.co_cat, '')) AS co_cat,
                RTRIM(ISNULL(c.cat_des, '')) AS cat_des,
                RTRIM(ISNULL(a.campo7, '')) AS campo7,
                RTRIM(ISNULL(au.co_ubicacion, '')) AS co_ubicacion,
                RTRIM(ISNULL(au.co_ubicacion2, '')) AS co_ubicacion2,
                RTRIM(ISNULL(au.co_ubicacion3, '')) AS co_ubicacion3
            FROM saArticulo a
            LEFT JOIN saLineaArticulo l ON a.co_lin = l.co_lin
            LEFT JOIN saCatArticulo c ON a.co_cat = c.co_cat
            LEFT JOIN (
                SELECT
                    LTRIM(RTRIM(co_art)) AS co_art_clean,
                    co_ubicacion,
                    co_ubicacion2,
                    co_ubicacion3,
                    ROW_NUMBER() OVER(PARTITION BY LTRIM(RTRIM(co_art)) ORDER BY co_alma ASC) AS rn
                FROM saArtUbicacion
                ${coAlma ? 'WHERE LTRIM(RTRIM(co_alma)) = LTRIM(RTRIM(@co_alma))' : ''}
            ) au ON LTRIM(RTRIM(a.co_art)) = au.co_art_clean AND au.rn = 1
            LEFT JOIN (
                SELECT
                    LTRIM(RTRIM(co_art)) AS co_art_clean,
                    co_uni,
                    ROW_NUMBER() OVER(PARTITION BY LTRIM(RTRIM(co_art)) ORDER BY uni_principal DESC) AS rn
                FROM saArtUnidad
            ) aun ON LTRIM(RTRIM(a.co_art)) = aun.co_art_clean AND aun.rn = 1
            LEFT JOIN saUnidad un ON LTRIM(RTRIM(aun.co_uni)) = LTRIM(RTRIM(un.co_uni))
            WHERE ${whereClause}
            ORDER BY
                CASE
                    WHEN LTRIM(RTRIM(a.co_art)) = LTRIM(RTRIM(@exact_q)) THEN 0
                    WHEN LTRIM(RTRIM(a.ref)) = LTRIM(RTRIM(@exact_q)) THEN 1
                    ELSE 2
                END,
                a.art_des ASC
        `);

        const rawRows = (result.recordset || []).map(row => ({
            ...row,
            descripcion: row.art_des,
            referencia: row.ref
        }));

        const qLower = search.toLowerCase();
        const sorted = sortBySearchRelevance(rawRows, search).sort((a, b) => {
            const aExact = String(a.co_art || '').trim().toLowerCase() === qLower ? 0 : 1;
            const bExact = String(b.co_art || '').trim().toLowerCase() === qLower ? 0 : 1;
            return aExact - bExact;
        });

        return res.status(200).json({
            success: true,
            count: sorted.length,
            data: sorted
        });
    } catch (error) {
        console.error('❌ [INVENTARIO FISICO ARTICULO CIEGO ERROR]:', error.message);
        return res.status(500).json({
            success: false,
            message: error.message || 'Error buscando artículo para conteo físico.'
        });
    }
});

module.exports = router;

