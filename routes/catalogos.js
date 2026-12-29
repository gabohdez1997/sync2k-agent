const express = require('express');
const router = express.Router();
const { sql, getPool, getMasterPool, getServers } = require('../db');
const { aggregateRead, aggregateUnique, paginatedResponse, executeWrite, writeResponse, padProfit, resolveServer } = require('../helpers/multiSede');
const { fetchBcvUsdRate, syncBcvRateForPool, runBcvAutoSync, getBcvSchedulerStatus } = require('../helpers/bcvSync');

/**
 * @swagger
 * tags:
 *   name: Catalogos
 *   description: Consultas de tablas maestras y catálogos (Líneas, Almacenes, etc.)
 */

/**
 * Helper genérico para catálogos simples: agrega, deduplica y ordena.
 */
async function catalogEndpoint(req, res, query, uniqueKey, sortKey, extraInputs = null) {
    try {
        const data = await aggregateUnique(req.sqlAuth, async (pool) => {
            const req = pool.request();
            if (extraInputs) extraInputs(req);
            const r = await req.query(query);
            return r.recordset;
        }, uniqueKey, sortKey);
        res.status(200).json({ success: true, count: data.length, data });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
}

// ── Líneas ─────────────────────────────────────────────────────────────────
/**
 * @swagger
 * /api/v1/catalogos/lineas:
 *   get:
 *     summary: Obtener lista de líneas de artículos
 *     tags: [Catalogos]
 *     responses:
 *       200:
 *         description: Lista de líneas
 */
router.get('/lineas', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_lin) AS co_lin, RTRIM(lin_des) AS lin_des FROM saLineaArticulo`,
        'co_lin', 'co_lin'
    )
);

/**
 * @swagger
 * /api/v1/catalogos/lineas:
 *   post:
 *     summary: Crear nueva línea de artículo (broadcast a todas las sedes)
 *     tags: [Catalogos]
 */
router.post('/lineas', async (req, res) => {
    const { co_lin, lin_des } = req.body;
    if (!co_lin || !lin_des) {
        return res.status(400).json({ success: false, message: 'Código (co_lin) y descripción (lin_des) son obligatorios.' });
    }
    try {
        const user = req.headers['x-profit-user'];
        if (!user || user.trim() === '') {
            return res.status(400).json({ success: false, message: 'Usuario de Profit no proporcionado. Configure su "ID Agente SQL" en la plataforma.' });
        }
        const outcome = await executeWrite(null, req.sqlAuth, async (pool, srv) => {
            const sucursalObj = (srv?.profit_branch_codes || []).find(b => b && b.is_default) || (srv?.profit_branch_codes || [])[0];
            const sucursal = (sucursalObj && typeof sucursalObj === 'object' ? sucursalObj.code : sucursalObj) || '01';

            // Verificar si ya existe
            const check = await pool.request()
                .input('co_lin', sql.Char(6), padProfit(co_lin, 6))
                .query(`SELECT co_lin FROM saLineaArticulo WHERE RTRIM(co_lin) = RTRIM(@co_lin)`);
            if (check.recordset.length > 0) {
                throw new Error(`La línea "${co_lin.trim()}" ya existe en esta sede.`);
            }

            const result = await pool.request()
                .input('co_lin', sql.Char(6), padProfit(co_lin, 6))
                .input('lin_des', sql.VarChar(60), lin_des.trim())
                .input('user', sql.Char(6), padProfit(user, 6))
                .input('sucu', sql.Char(6), padProfit(sucursal, 6))
                .query(`
                    INSERT INTO saLineaArticulo (
                        co_lin, lin_des, dis_cen, co_imun, co_reten, comi_lin, comi_lin2,
                        i_lin_des, va, movil,
                        campo1, campo2, campo3, campo4, campo5, campo6, campo7, campo8,
                        co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo,
                        revisado, trasnfe, rowguid, feccom, numcom
                    ) VALUES (
                        @co_lin, @lin_des, NULL, NULL, NULL, 0.00, 0.00,
                        '', '0', '0',
                        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                        @user, @sucu, GETDATE(), @user, @sucu, GETDATE(),
                        NULL, NULL, NEWID(), NULL, NULL
                    )
                `);
            
            if (result.rowsAffected[0] === 0) {
                throw new Error(`El registro fue rechazado por la BD (usuario '${user}' inválido u otra regla de negocio).`);
            }
            return { message: 'Línea creada.' };
        });
        return writeResponse(res, outcome);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/catalogos/lineas/{co_lin}:
 *   put:
 *     summary: Actualizar descripción de una línea (broadcast a todas las sedes)
 *     tags: [Catalogos]
 */
router.put('/lineas/:co_lin', async (req, res) => {
    const co_lin = req.params.co_lin;
    const { lin_des } = req.body;
    if (!lin_des) {
        return res.status(400).json({ success: false, message: 'La descripción (lin_des) es obligatoria.' });
    }
    try {
        const user = req.headers['x-profit-user'];
        if (!user || user.trim() === '') {
            return res.status(400).json({ success: false, message: 'Usuario de Profit no proporcionado. Configure su "ID Agente SQL" en la plataforma.' });
        }
        const outcome = await executeWrite(null, req.sqlAuth, async (pool, srv) => {
            const sucursalObj = (srv?.profit_branch_codes || []).find(b => b && b.is_default) || (srv?.profit_branch_codes || [])[0];
            const sucursal = (sucursalObj && typeof sucursalObj === 'object' ? sucursalObj.code : sucursalObj) || '01';

            const result = await pool.request()
                .input('co_lin', sql.Char(6), padProfit(co_lin, 6))
                .input('lin_des', sql.VarChar(60), lin_des.trim())
                .input('user', sql.Char(6), padProfit(user, 6))
                .input('sucu', sql.Char(6), padProfit(sucursal, 6))
                .query(`
                    UPDATE saLineaArticulo
                    SET lin_des = @lin_des,
                        co_us_mo = @user,
                        co_sucu_mo = @sucu,
                        fe_us_mo = GETDATE()
                    WHERE RTRIM(co_lin) = RTRIM(@co_lin)
                `);
            
            if (result.rowsAffected[0] === 0) {
                throw new Error(`El registro no fue actualizado (usuario '${user}' inválido, código no existe, u otra regla de negocio).`);
            }
            return { message: 'Línea actualizada.' };
        });
        return writeResponse(res, outcome);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

// ── SubLíneas (filtro opcional ?co_lin=XX) ──────────────────────────────────
router.get('/sublineas', async (req, res) => {
    const { co_lin } = req.query;
    const query = `SELECT RTRIM(co_subl) AS co_subl, RTRIM(subl_des) AS subl_des, RTRIM(co_lin) AS co_lin FROM saSubLinea`
        + (co_lin ? ` WHERE RTRIM(co_lin) = @co_lin` : ``);
    try {
        const data = await aggregateUnique(req.sqlAuth, async (pool) => {
            const r = pool.request();
            if (co_lin) r.input('co_lin', sql.VarChar, co_lin);
            return (await r.query(query)).recordset;
        }, 'co_subl', 'co_subl');
        res.status(200).json({ success: true, count: data.length, data });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/catalogos/sublineas:
 *   post:
 *     summary: Crear nueva sublínea de artículo (broadcast a todas las sedes)
 *     tags: [Catalogos]
 */
router.post('/sublineas', async (req, res) => {
    const { co_subl, subl_des, co_lin } = req.body;
    if (!co_subl || !subl_des || !co_lin) {
        return res.status(400).json({ success: false, message: 'Código (co_subl), descripción (subl_des) y línea (co_lin) son obligatorios.' });
    }
    try {
        const user = req.headers['x-profit-user'];
        if (!user || user.trim() === '') {
            return res.status(400).json({ success: false, message: 'Usuario de Profit no proporcionado. Configure su "ID Agente SQL" en la plataforma.' });
        }
        const outcome = await executeWrite(null, req.sqlAuth, async (pool, srv) => {
            const sucursalObj = (srv?.profit_branch_codes || []).find(b => b && b.is_default) || (srv?.profit_branch_codes || [])[0];
            const sucursal = (sucursalObj && typeof sucursalObj === 'object' ? sucursalObj.code : sucursalObj) || '01';

            const check = await pool.request()
                .input('co_subl', sql.Char(6), padProfit(co_subl, 6))
                .query(`SELECT co_subl FROM saSubLinea WHERE RTRIM(co_subl) = RTRIM(@co_subl)`);
            if (check.recordset.length > 0) {
                throw new Error(`La sublínea "${co_subl.trim()}" ya existe en esta sede.`);
            }

            const result = await pool.request()
                .input('co_subl', sql.Char(6), padProfit(co_subl, 6))
                .input('subl_des', sql.VarChar(60), subl_des.trim())
                .input('co_lin', sql.Char(6), padProfit(co_lin, 6))
                .input('user', sql.Char(6), padProfit(user, 6))
                .input('sucu', sql.Char(6), padProfit(sucursal, 6))
                .query(`
                    INSERT INTO saSubLinea (
                        co_lin, co_subl, subl_des, co_imun, co_reten, i_subl_des, movil,
                        campo1, campo2, campo3, campo4, campo5, campo6, campo7, campo8,
                        co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo,
                        revisado, trasnfe, rowguid
                    ) VALUES (
                        @co_lin, @co_subl, @subl_des, NULL, NULL, NULL, '0',
                        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                        @user, @sucu, GETDATE(), @user, @sucu, GETDATE(),
                        NULL, NULL, NEWID()
                    )
                `);
            
            if (result.rowsAffected[0] === 0) {
                throw new Error(`El registro fue rechazado por la BD (usuario ${user} inválido u otra regla de negocio).`);
            }
            return { message: 'Sublínea creada.' };
        });
        return writeResponse(res, outcome);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/catalogos/sublineas/{co_subl}:
 *   put:
 *     summary: Actualizar una sublínea (broadcast a todas las sedes)
 *     tags: [Catalogos]
 */
router.put('/sublineas/:co_subl', async (req, res) => {
    const co_subl = req.params.co_subl;
    const { subl_des, co_lin } = req.body;
    if (!subl_des) {
        return res.status(400).json({ success: false, message: 'La descripción (subl_des) es obligatoria.' });
    }
    try {
        const user = req.headers['x-profit-user'];
        if (!user || user.trim() === '') {
            return res.status(400).json({ success: false, message: 'Usuario de Profit no proporcionado. Configure su "ID Agente SQL" en la plataforma.' });
        }
        const outcome = await executeWrite(null, req.sqlAuth, async (pool, srv) => {
            const sucursalObj = (srv?.profit_branch_codes || []).find(b => b && b.is_default) || (srv?.profit_branch_codes || [])[0];
            const sucursal = (sucursalObj && typeof sucursalObj === 'object' ? sucursalObj.code : sucursalObj) || '01';

            const updateFields = [`subl_des = @subl_des`, `co_us_mo = @user`, `co_sucu_mo = @sucu`, `fe_us_mo = GETDATE()`];
            const r = pool.request()
                .input('co_subl', sql.Char(6), padProfit(co_subl, 6))
                .input('subl_des', sql.VarChar(60), subl_des.trim())
                .input('user', sql.Char(6), padProfit(user, 6))
                .input('sucu', sql.Char(6), padProfit(sucursal, 6));

            if (co_lin) {
                r.input('co_lin', sql.Char(6), padProfit(co_lin, 6));
                updateFields.push(`co_lin = @co_lin`);
            }

            const result = await r.query(`UPDATE saSubLinea SET ${updateFields.join(', ')} WHERE RTRIM(co_subl) = RTRIM(@co_subl)`);
            
            if (result.rowsAffected[0] === 0) {
                throw new Error(`El registro no fue actualizado (usuario '${user}' inválido, código no existe, u otra regla de negocio).`);
            }
            return { message: 'Sublínea actualizada.' };
        });
        return writeResponse(res, outcome);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

// ── Categorías (filtro opcional ?co_subl=XX o ?co_lin=XX) ─────────────────
router.get('/categorias', async (req, res) => {
    const { co_subl, co_lin } = req.query;
    let query = `
        SELECT DISTINCT 
            RTRIM(c.co_cat) AS co_cat, 
            RTRIM(c.cat_des) AS cat_des,
            RTRIM(a.co_subl) AS co_subl,
            RTRIM(a.co_lin) AS co_lin
        FROM saCatArticulo c
        LEFT JOIN (
            SELECT DISTINCT co_cat, co_subl, co_lin 
            FROM saArticulo 
            WHERE co_cat IS NOT NULL
        ) a ON c.co_cat = a.co_cat
        WHERE 1 = 1
    `;
    if (co_subl) query += ` AND RTRIM(a.co_subl) = @co_subl`;
    if (co_lin) query += ` AND RTRIM(a.co_lin) = @co_lin`;

    try {
        const data = await aggregateUnique(req.sqlAuth, async (pool) => {
            const r = pool.request();
            if (co_subl) r.input('co_subl', sql.VarChar, co_subl);
            if (co_lin) r.input('co_lin', sql.VarChar, co_lin);
            return (await r.query(query)).recordset;
        }, 'co_cat', 'co_cat');
        res.status(200).json({ success: true, count: data.length, data });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/catalogos/categorias:
 *   post:
 *     summary: Crear nueva categoría de artículo (broadcast a todas las sedes)
 *     tags: [Catalogos]
 */
router.post('/categorias', async (req, res) => {
    const { co_cat, cat_des } = req.body;
    if (!co_cat || !cat_des) {
        return res.status(400).json({ success: false, message: 'Código (co_cat) y descripción (cat_des) son obligatorios.' });
    }
    try {
        const user = req.headers['x-profit-user'];
        if (!user || user.trim() === '') {
            return res.status(400).json({ success: false, message: 'Usuario de Profit no proporcionado. Configure su "ID Agente SQL" en la plataforma.' });
        }
        const outcome = await executeWrite(null, req.sqlAuth, async (pool, srv) => {
            const sucursalObj = (srv?.profit_branch_codes || []).find(b => b && b.is_default) || (srv?.profit_branch_codes || [])[0];
            const sucursal = (sucursalObj && typeof sucursalObj === 'object' ? sucursalObj.code : sucursalObj) || '01';

            const check = await pool.request()
                .input('co_cat', sql.Char(6), padProfit(co_cat, 6))
                .query(`SELECT co_cat FROM saCatArticulo WHERE RTRIM(co_cat) = RTRIM(@co_cat)`);
            if (check.recordset.length > 0) {
                throw new Error(`La categoría "${co_cat.trim()}" ya existe en esta sede.`);
            }

            const result = await pool.request()
                .input('co_cat', sql.Char(6), padProfit(co_cat, 6))
                .input('cat_des', sql.VarChar(60), cat_des.trim())
                .input('user', sql.Char(6), padProfit(user, 6))
                .input('sucu', sql.Char(6), padProfit(sucursal, 6))
                .query(`
                    INSERT INTO saCatArticulo (
                        co_cat, cat_des, co_imun, co_reten, feccom, numcom, dis_cen, movil,
                        campo1, campo2, campo3, campo4, campo5, campo6, campo7, campo8,
                        co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo,
                        revisado, trasnfe, rowguid
                    ) VALUES (
                        @co_cat, @cat_des, NULL, NULL, NULL, NULL, NULL, '0',
                        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                        @user, @sucu, GETDATE(), @user, @sucu, GETDATE(),
                        NULL, NULL, NEWID()
                    )
                `);
            
            if (result.rowsAffected[0] === 0) {
                throw new Error(`El registro fue rechazado por la BD (usuario ${user} inválido u otra regla de negocio).`);
            }
            return { message: 'Categoría creada.' };
        });
        return writeResponse(res, outcome);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/catalogos/categorias/{co_cat}:
 *   put:
 *     summary: Actualizar descripción de una categoría (broadcast a todas las sedes)
 *     tags: [Catalogos]
 */
router.put('/categorias/:co_cat', async (req, res) => {
    const co_cat = req.params.co_cat;
    const { cat_des } = req.body;
    if (!cat_des) {
        return res.status(400).json({ success: false, message: 'La descripción (cat_des) es obligatoria.' });
    }
    try {
        const user = req.headers['x-profit-user'];
        if (!user || user.trim() === '') {
            return res.status(400).json({ success: false, message: 'Usuario de Profit no proporcionado. Configure su "ID Agente SQL" en la plataforma.' });
        }
        const outcome = await executeWrite(null, req.sqlAuth, async (pool, srv) => {
            const sucursalObj = (srv?.profit_branch_codes || []).find(b => b && b.is_default) || (srv?.profit_branch_codes || [])[0];
            const sucursal = (sucursalObj && typeof sucursalObj === 'object' ? sucursalObj.code : sucursalObj) || '01';

            const result = await pool.request()
                .input('co_cat', sql.Char(6), padProfit(co_cat, 6))
                .input('cat_des', sql.VarChar(60), cat_des.trim())
                .input('user', sql.Char(6), padProfit(user, 6))
                .input('sucu', sql.Char(6), padProfit(sucursal, 6))
                .query(`
                    UPDATE saCatArticulo
                    SET cat_des = @cat_des,
                        co_us_mo = @user,
                        co_sucu_mo = @sucu,
                        fe_us_mo = GETDATE()
                    WHERE RTRIM(co_cat) = RTRIM(@co_cat)
                `);
            
            if (result.rowsAffected[0] === 0) {
                throw new Error(`El registro no fue actualizado (usuario '${user}' inválido, código no existe, u otra regla de negocio).`);
            }
            return { message: 'Categoría actualizada.' };
        });
        return writeResponse(res, outcome);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

// ── Unidades de Medida ──────────────────────────────────────────────────────
router.get('/unidades', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_uni) AS co_uni, RTRIM(des_uni) AS des_uni FROM saUnidad`,
        'co_uni', 'co_uni'
    )
);

// ── Colores ─────────────────────────────────────────────────────────────────
router.get('/colores', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_color) AS co_color, RTRIM(des_color) AS des_color FROM saColor`,
        'co_color', 'co_color'
    )
);

// ── Ubicaciones ─────────────────────────────────────────────────────────────
router.get('/ubicaciones', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_ubicacion) AS co_ubicacion, RTRIM(des_ubicacion) AS des_ubicacion FROM saUbicacion`,
        'co_ubicacion', 'co_ubicacion'
    )
);

// ── Procedencias ────────────────────────────────────────────────────────────
router.get('/procedencias', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(cod_proc) AS cod_proc, RTRIM(des_proc) AS des_proc FROM saProcedencia`,
        'cod_proc', 'cod_proc'
    )
);

// ── Vendedores ──────────────────────────────────────────────────────────────
router.get('/vendedores', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_ven) AS co_ven, RTRIM(ven_des) AS ven_des FROM saVendedor`,
        'co_ven', 'ven_des'
    )
);

// ── Zonas ───────────────────────────────────────────────────────────────────
router.get('/zonas', async (req, res) => {
    console.log('[CATALOGOS] Consultando zonas...');
    try {
        const data = await aggregateUnique(req.sqlAuth, async (pool) => {
            const r = await pool.request().query(`SELECT RTRIM(co_zon) AS co_zon, RTRIM(zon_des) AS zon_des FROM saZona`);
            return r.recordset;
        }, 'co_zon', 'zon_des');
        console.log(`[CATALOGOS] Zonas encontradas: ${data.length}`);
        res.status(200).json({ success: true, count: data.length, data });
    } catch (error) {
        console.error('[CATALOGOS] Error en zonas:', error.message);
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

// ── Segmentos ───────────────────────────────────────────────────────────────
router.get('/segmentos', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_seg) AS co_seg, RTRIM(seg_des) AS seg_des FROM saSegmento`,
        'co_seg', 'seg_des'
    )
);

// ── Monedas ─────────────────────────────────────────────────────────────────
router.get('/monedas', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(m.co_mone) AS co_mone, RTRIM(m.mone_des) AS mone_des,
                CAST(CASE WHEN LTRIM(RTRIM(m.co_mone)) = LTRIM(RTRIM(p.g_moneda)) THEN 1 ELSE 0 END AS BIT) AS is_default
         FROM saMoneda m CROSS JOIN (SELECT TOP 1 g_moneda FROM par_emp) p`,
        'co_mone', 'mone_des'
    )
);

// ── Condiciones de Pago ─────────────────────────────────────────────────────
router.get(['/condiciones_pago', '/condiciones-pago'], (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_cond) AS co_cond, RTRIM(cond_des) AS cond_des, CAST(dias_cred AS INT) AS dias_cred FROM saCondicionPago`,
        'co_cond', 'cond_des'
    )
);

// ── Exportar todas las condiciones de pago de la sede ────────────────────────
router.get(['/condiciones-pago/export-all', '/condiciones_pago/export-all'], async (req, res) => {
    try {
        const srv = resolveServer(req);
        if (!srv) return res.status(404).json({ success: false, message: 'No hay sede disponible.' });

        const pool = await getPool(srv.id, req.sqlAuth);
        const result = await pool.request().query(
            `SELECT RTRIM(co_cond) AS co_cond, RTRIM(cond_des) AS cond_des, 
                    ISNULL(dias_cred, 0) AS dias_cred,
                    RTRIM(campo1) AS campo1, RTRIM(campo2) AS campo2, RTRIM(campo3) AS campo3, RTRIM(campo4) AS campo4,
                    RTRIM(campo5) AS campo5, RTRIM(campo6) AS campo6, RTRIM(campo7) AS campo7, RTRIM(campo8) AS campo8
             FROM saCondicionPago`
        );

        return res.status(200).json({
            success: true,
            sede_id: srv.id,
            sede_nombre: srv.name,
            count: result.recordset.length,
            data: result.recordset
        });
    } catch (error) {
        console.error('[CONDICIONES PAGO EXPORT ERROR]:', error);
        res.status(500).json({ success: false, message: 'Error exportando condiciones de pago', error: error.message });
    }
});

// ── Importar lote de condiciones de pago ─────────────────────────────────────
router.post(['/condiciones-pago/import-batch', '/condiciones_pago/import-batch'], async (req, res) => {
    try {
        const { items } = req.body;
        if (!Array.isArray(items) || items.length === 0) {
            return res.status(200).json({ success: true, migrated: 0, errors: [] });
        }

        const srv = resolveServer(req);
        if (!srv) return res.status(404).json({ success: false, message: 'No hay sede disponible.' });

        const pool = await getPool(srv.id, req.sqlAuth);
        const auditUser = (req.profitUser || req.sqlAuth?.user || '01').substring(0, 6).toUpperCase();
        const sucuCode = (srv.profit_branch_codes || [])[0]?.code || (srv.profit_branch_codes || [])[0] || '01';

        let migratedCount = 0;
        const errors = [];

        const existingRes = await pool.request().query('SELECT RTRIM(co_cond) AS co_cond FROM saCondicionPago');
        const existingSet = new Set(existingRes.recordset.map(r => (r.co_cond || '').trim().toUpperCase()));

        for (const item of items) {
            const co_cond = (item.co_cond || '').trim().toUpperCase();
            if (!co_cond || existingSet.has(co_cond)) continue;

            const cond_des = String(item.cond_des || '').trim().substring(0, 60);
            const dias_cred = parseInt(item.dias_cred) || 0;

            try {
                let spSuccess = false;
                try {
                    const r = new sql.Request(pool);
                    r.input('sCo_Cond',    sql.Char(6),           padProfit(co_cond, 6));
                    r.input('sCond_Des',   sql.VarChar(60),       cond_des);
                    r.input('iDias_Cred',  sql.Int,               dias_cred);
                    r.input('sCampo1',     sql.VarChar(60),       item.campo1 || null);
                    r.input('sCampo2',     sql.VarChar(60),       item.campo2 || null);
                    r.input('sCampo3',     sql.VarChar(60),       item.campo3 || null);
                    r.input('sCampo4',     sql.VarChar(60),       item.campo4 || null);
                    r.input('sCampo5',     sql.VarChar(60),       item.campo5 || null);
                    r.input('sCampo6',     sql.VarChar(60),       item.campo6 || null);
                    r.input('sCampo7',     sql.VarChar(60),       item.campo7 || null);
                    r.input('sCampo8',     sql.VarChar(60),       item.campo8 || null);
                    r.input('sCo_Us_In',   sql.Char(6),           padProfit(auditUser, 6));
                    r.input('sCo_Sucu_In', sql.Char(6),           padProfit(sucuCode, 6));
                    r.input('sMaquina',    sql.VarChar(60),       'SYNC2K');
                    r.input('gRowguid',    sql.UniqueIdentifier,  null);
                    await r.execute('pInsertarCondicionPago');
                    spSuccess = true;
                } catch (spErr) {
                    spSuccess = false;
                }

                if (!spSuccess) {
                    const rDirect = new sql.Request(pool);
                    rDirect.input('co_cond',   sql.Char(6),     padProfit(co_cond, 6));
                    rDirect.input('cond_des',  sql.VarChar(60), cond_des);
                    rDirect.input('dias_cred', sql.Int,         dias_cred);
                    rDirect.input('audit_user',sql.Char(6),     padProfit(auditUser, 6));
                    rDirect.input('sucu_code', sql.Char(6),     padProfit(sucuCode, 6));
                    await rDirect.query(`
                        IF NOT EXISTS (SELECT 1 FROM saCondicionPago WHERE LTRIM(RTRIM(co_cond)) = LTRIM(RTRIM(@co_cond)))
                        BEGIN
                            INSERT INTO saCondicionPago (co_cond, cond_des, dias_cred, co_us_in, fe_us_in, co_us_mo, fe_us_mo, co_sucu_in, co_sucu_mo, rowguid)
                            VALUES (@co_cond, @cond_des, @dias_cred, @audit_user, GETDATE(), @audit_user, GETDATE(), @sucu_code, @sucu_code, NEWID())
                        END
                    `);
                }

                existingSet.add(co_cond);
                migratedCount++;
            } catch (err) {
                errors.push(`Condición ${co_cond} (${cond_des}): ${err.message}`);
            }
        }

        return res.status(200).json({
            success: true,
            sede_id: srv.id,
            sede_nombre: srv.name,
            migrated: migratedCount,
            errors
        });
    } catch (error) {
        console.error('[CONDICIONES PAGO IMPORT BATCH ERROR]:', error);
        res.status(500).json({ success: false, message: 'Error importando lote de condiciones de pago', error: error.message });
    }
});

// ── Almacenes ───────────────────────────────────────────────────────────────
// Almacenes se exponen CON sede_id porque pueden diferir entre sedes
/**
 * @swagger
 * /api/v1/catalogos/almacenes:
 *   get:
 *     summary: Obtener lista de almacenes (discriminado por sede)
 *     tags: [Catalogos]
 *     responses:
 *       200:
 *         description: Lista de almacenes
 */
router.get('/almacenes', async (req, res) => {
    try {
        const requestedSede = req.query.sede || req.query.sede_id;
        const data = await aggregateRead(req.sqlAuth, async (pool, srv) => {
            // Si se especificó una sede y no es ésta, ignorar
            if (requestedSede && requestedSede !== 'Todas' && srv.id !== requestedSede && srv.name !== requestedSede) {
                return [];
            }

            const r = pool.request();
            const includeTemp = String(req.query.include_temp || '').toLowerCase() === 'true';
            let query = `SELECT RTRIM(co_alma) AS co_alma, RTRIM(des_alma) AS des_alma, alm_temp, noventa, nocompra FROM saAlmacen`;

            const conditions = [];
            if (!includeTemp) {
                conditions.push(`ISNULL(alm_temp, 0) = 0`);
            }

            // Filtrar por los códigos de sucursal de Profit asociados a esta sede
            const codes = (srv.profit_branch_codes || []).map(c => typeof c === 'string' ? c : c.code).filter(Boolean);
            if (codes.length > 0) {
                const params = codes.map((c, i) => `@c${i}`).join(',');
                codes.forEach((c, i) => r.input(`c${i}`, sql.Char, c));
                conditions.push(`co_sucur IN (${params})`);
            }

            if (conditions.length > 0) {
                query += ` WHERE ${conditions.join(' AND ')}`;
            }

            const result = await r.query(query);
            return result.recordset.map(a => ({ ...a, sede_id: srv.id, sede_nombre: srv.name }));
        });
        data.sort((a, b) => a.des_alma.localeCompare(b.des_alma));
        res.status(200).json({ success: true, count: data.length, data });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

// ── Precios (lista de listas de precios) ────────────────────────────────────
router.get('/precios', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_precio) AS co_precio, RTRIM(prec_des) AS prec_des FROM saListaPrecio`,
        'co_precio', 'prec_des'
    )
);

// ── Tipos de Cliente ────────────────────────────────────────────────────────
router.get('/tipos_cliente', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(tip_cli) AS tip_cli, RTRIM(des_tipo) AS des_tipo FROM saTipoCliente`,
        'tip_cli', 'des_tipo'
    )
);

// ── Tasa de cambio ──────────────────────────────────────────────────────────
/**
 * @swagger
 * /api/v1/catalogos/tasa:
 *   get:
 *     summary: Obtener tasa de cambio (BCV) actual por sede
 *     tags: [Catalogos]
 *     responses:
 *       200:
 *         description: Tasa de cambio por sede
 */
router.get('/tasa', async (req, res) => {
    const targetDate = (req.query.fecha || '').trim();
    try {
        const data = await aggregateRead(req.sqlAuth, async (pool, srv) => {
            const r = pool.request();
            let query;
            if (targetDate) {
                r.input('targetDate', sql.VarChar(10), targetDate);
                query = `
                    SELECT TOP 1 
                        RTRIM(co_mone) AS co_mone, 
                        tasa_v AS tasa, 
                        tasa_c,
                        CONVERT(VARCHAR(10), fecha, 120) AS fecha_str,
                        fecha,
                        CASE WHEN CONVERT(VARCHAR(10), fecha, 120) = @targetDate THEN 1 ELSE 0 END AS es_exacta
                    FROM saTasa
                    WHERE LTRIM(RTRIM(co_mone)) IN ('USD', 'US$', 'DOL', '$', 'US')
                      AND CONVERT(VARCHAR(10), fecha, 120) <= @targetDate
                    ORDER BY fecha DESC
                `;
            } else {
                query = `
                    SELECT TOP 1 
                        RTRIM(co_mone) AS co_mone, 
                        tasa_v AS tasa, 
                        tasa_c,
                        CONVERT(VARCHAR(10), fecha, 120) AS fecha_str,
                        fecha,
                        1 AS es_exacta
                    FROM saTasa
                    WHERE LTRIM(RTRIM(co_mone)) IN ('USD', 'US$', 'DOL', '$', 'US')
                    ORDER BY fecha DESC
                `;
            }
            const resQ = await r.query(query);
            return resQ.recordset.map(t => ({ ...t, sede_id: srv.id, sede_nombre: srv.name }));
        });
        res.status(200).json({ success: true, count: data.length, data, fechaConsultada: targetDate || null });
    } catch (error) {
        console.error('[TASA] Error Crítico:', error.message);
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/catalogos/tasa/history:
 *   get:
 *     summary: Historial de tasas registradas en Profit Plus
 *     tags: [Catalogos]
 *     parameters:
 *       - in: query
 *         name: limit
 *         schema:
 *           type: integer
 *           default: 7
 *     responses:
 *       200:
 *         description: Historial de tasas por fecha
 */
router.get('/tasa/history', async (req, res) => {
    try {
        const limit = parseInt(req.query.limit) || 7;
        const data = await aggregateRead(req.sqlAuth, async (pool, srv) => {
            const r = await pool.request()
                .input('limit', sql.Int, limit)
                .query(`
                    SELECT TOP (@limit)
                        RTRIM(co_mone) AS co_mone,
                        tasa_v AS tasa,
                        tasa_c,
                        CONVERT(VARCHAR(10), fecha, 120) AS fecha_str,
                        fecha
                    FROM saTasa
                    WHERE LTRIM(RTRIM(co_mone)) IN ('USD', 'US$', 'DOL', '$', 'US')
                    ORDER BY fecha DESC
                `);
            return r.recordset.map(t => ({ ...t, sede_id: srv.id, sede_nombre: srv.name }));
        });
        res.status(200).json({ success: true, count: data.length, data });
    } catch (error) {
        console.error('[TASA HISTORY] Error:', error.message);
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/catalogos/tasa:
 *   post:
 *     summary: Actualizar la tasa cambiaria en todas las sedes
 *     tags: [Catalogos]
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             properties:
 *               tasa:
 *                 type: number
 *     responses:
 *       200:
 *         description: Tasa actualizada exitosamente
 */
router.post('/tasa', async (req, res) => {
    let { tasa } = req.body;
    if (!tasa || isNaN(tasa) || Number(tasa) <= 0) {
        return res.status(400).json({ success: false, message: 'Tasa inválida.' });
    }

    tasa = Math.round(Number(tasa) * 100) / 100;
    const user = (req.sqlAuth && req.sqlAuth.user) || req.headers['x-profit-user'] || 'PROFIT';

    try {
        const outcome = await executeWrite(null, req.sqlAuth, async (pool, srv) => {
            const syncRes = await syncBcvRateForPool(pool, {
                bcvRate: tasa,
                user,
                sedeName: srv?.name
            });
            return {
                message: syncRes.updated
                    ? `Nueva tasa registrada correctamente (${syncRes.previousRate ?? 'N/A'} -> ${syncRes.newRate}).`
                    : `La tasa ya coincide con el último registro (${syncRes.previousRate}).`,
                ...syncRes
            };
        });

        return writeResponse(res, outcome);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/catalogos/tasa/sync-bcv:
 *   post:
 *     summary: Consultar tasa actual del BCV y registrar en saTasa si es diferente a la última registrada
 *     tags: [Catalogos]
 *     responses:
 *       200:
 *         description: Resultado de la sincronización BCV
 */
router.post('/tasa/sync-bcv', async (req, res) => {
    try {
        const user = (req.sqlAuth && req.sqlAuth.user) || req.headers['x-profit-user'] || 'PROFIT';
        const dryRun = Boolean(req.body && req.body.dryRun);
        const result = await runBcvAutoSync({
            trigger: dryRun ? 'manual-api-dry-run' : 'manual-api',
            user,
            sqlAuth: req.sqlAuth,
            dryRun
        });

        if (!result.bcv) {
            return res.status(502).json({
                ...result,
                message: result.error || 'No se pudo obtener la tasa oficial del BCV.'
            });
        }

        const anyOk = result.results.some(r => r.success);
        const allOk = result.results.length > 0 && result.results.every(r => r.success);
        const status = allOk ? 200 : anyOk ? 207 : 500;

        return res.status(status).json(result);
    } catch (error) {
        console.error('[TASA SYNC-BCV] Error:', error.message);
        return res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

/**
 * @swagger
 * /api/v1/catalogos/tasa/sync-bcv/status:
 *   get:
 *     summary: Estado del programador automático diario BCV (6:00 AM Caracas)
 *     tags: [Catalogos]
 *     responses:
 *       200:
 *         description: Estado actual y última ejecución
 */
router.get('/tasa/sync-bcv/status', (req, res) => {
    res.status(200).json({
        success: true,
        ...getBcvSchedulerStatus()
    });
});

// ── Tasa BCV (scraping directo desde bcv.org.ve) ────────────────────────────
/**
 * @swagger
 * /api/v1/catalogos/bcv:
 *   get:
 *     summary: Obtener tasa del dólar publicada por el BCV (scraping en tiempo real)
 *     tags: [Catalogos]
 *     responses:
 *       200:
 *         description: Tasa del dólar USD obtenida de bcv.org.ve
 */
router.get('/bcv', async (req, res) => {
    try {
        const bcv = await fetchBcvUsdRate();
        console.log(`[BCV] Tasa USD obtenida: ${bcv.rawTasa} (redondeada: ${bcv.tasa}, ${bcv.metodo})`);
        res.status(200).json({
            success: true,
            tasa: bcv.rawTasa,
            tasa_redondeada: bcv.tasa,
            moneda: bcv.moneda,
            fuente: bcv.fuente,
            metodo: bcv.metodo,
            fecha_bcv: bcv.fechaBcv,
            fecha: bcv.fecha
        });
    } catch (error) {
        if (error.code === 'BCV_PARSE_ERROR') {
            console.warn('[BCV] No se pudo extraer la tasa del HTML');
            return res.status(404).json({
                success: false,
                message: 'No se pudo extraer la tasa del dólar de bcv.org.ve.'
            });
        }
        console.error('[BCV] Error al consultar bcv.org.ve:', error.message);
        res.status(502).json({
            success: false,
            message: `Error al conectar con bcv.org.ve: ${error.message}`
        });
    }
});

// ── Cajas ───────────────────────────────────────────────────────────────────
router.get('/cajas', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(cod_caja) AS cod_caja, RTRIM(descrip) AS descrip, RTRIM(co_mone) AS co_mone FROM saCaja`,
        'cod_caja', 'descrip'
    )
);

// ── Cuentas Bancarias ───────────────────────────────────────────────────────
router.get('/cuentas_bancarias', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(cod_cta) AS cod_cta, RTRIM(num_cta) AS descrip, RTRIM(co_mone) AS co_mone, RTRIM(num_cta) AS num_cta FROM saCuentaBancaria`,
        'cod_cta', 'cod_cta'
    )
);

// ── Bancos ──────────────────────────────────────────────────────────────────
router.get('/bancos', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_ban) AS co_ban, RTRIM(des_ban) AS ban_des, RTRIM(des_ban) AS des_ban FROM saBanco`,
        'co_ban', 'ban_des'
    )
);

// ── Tarjetas de Crédito / Débito ────────────────────────────────────────────
router.get('/tarjetas_credito', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(co_tar) AS co_tar, RTRIM(des_tar) AS tar_des FROM saTarjetaCredito`,
        'co_tar', 'tar_des'
    )
);

// ── Tipos de Proveedor ──────────────────────────────────────────────────────
router.get('/tipos_proveedor', (req, res) =>
    catalogEndpoint(req, res,
        `SELECT RTRIM(tip_pro) AS tip_pro, RTRIM(des_tipo) AS des_tipo FROM saTipoProveedor`,
        'tip_pro', 'des_tipo'
    )
);

// ── Tipos de Precio (saTipoPrecio) ──────────────────────────────────────────
router.get('/tipos-precio', async (req, res) => {
    try {
        const requestedSede = String(req.query.sede || req.headers['x-branch-id'] || '').trim().toLowerCase();
        const query = `
            SELECT LTRIM(RTRIM(co_precio)) AS co_precio,
                   LTRIM(RTRIM(des_precio)) AS des_precio
            FROM saTipoPrecio
            ORDER BY TRY_CAST(LTRIM(RTRIM(co_precio)) AS INT), co_precio
        `;

        let data = [];
        const servers = getServers();
        const targetSrv = requestedSede
            ? servers.find(s => String(s.id).toLowerCase() === requestedSede || String(s.name || '').toLowerCase() === requestedSede)
            : null;

        if (targetSrv) {
            const pool = await getPool(targetSrv.id, req.sqlAuth);
            const r = await pool.request().query(query);
            data = r.recordset || [];
        } else {
            data = await aggregateUnique(req.sqlAuth, async (pool) => {
                const r = await pool.request().query(query);
                return r.recordset || [];
            }, 'co_precio');
        }

        data.sort((a, b) => {
            const ca = String(a.co_precio || '').trim();
            const cb = String(b.co_precio || '').trim();
            const na = /^\d+$/.test(ca) ? parseInt(ca, 10) : Number.MAX_SAFE_INTEGER;
            const nb = /^\d+$/.test(cb) ? parseInt(cb, 10) : Number.MAX_SAFE_INTEGER;
            if (na !== nb) return na - nb;
            return ca.localeCompare(cb);
        });

        res.status(200).json({ success: true, count: data.length, data });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error al consultar tipos de precio.', error: error.message });
    }
});

// ── Tipos y Porcentajes de I.V.A. (saImpuestoSobreVentaReng) ────────────────
router.get('/impuestos-iva', async (req, res) => {
    const TAX_NAMES = {
        '1': 'Tasa General',
        '2': 'Tasa Reducida',
        '3': 'Tasa Suntuaria',
        '4': 'Exento',
        '5': 'No Sujeto',
        '6': 'Sin Derecho a Crédito',
        '7': 'Exonerado',
        '8': 'Percibido',
        '9': 'Otros'
    };

    try {
        const requestedSede = String(req.query.sede || req.headers['x-branch-id'] || '').trim().toLowerCase();
        const query = `
            SELECT LTRIM(RTRIM(tipo_imp)) AS tipo_imp,
                   ISNULL(porc_tasa, 0) AS porc_tasa,
                   ISNULL(porc_suntuario, 0) AS porc_suntuario,
                   CAST(ISNULL(ventas, 0) AS BIT) AS ventas,
                   CAST(ISNULL(compras, 0) AS BIT) AS compras,
                   CONVERT(VARCHAR(10), fecha, 120) AS fecha
            FROM saImpuestoSobreVentaReng
            WHERE fecha = (SELECT MAX(fecha) FROM saImpuestoSobreVentaReng WHERE fecha <= GETDATE())
            ORDER BY TRY_CAST(LTRIM(RTRIM(tipo_imp)) AS INT), tipo_imp
        `;

        const mapRow = (r) => {
            const tipo = String(r.tipo_imp || '').trim();
            const tasa = Number(r.porc_tasa || 0);
            const suntuario = Number(r.porc_suntuario || 0);
            const porcentaje = tasa + suntuario;
            return {
                tipo_imp: tipo,
                nombre: TAX_NAMES[tipo] || `Tipo ${tipo}`,
                porc_tasa: tasa,
                porc_suntuario: suntuario,
                porcentaje,
                ventas: Boolean(r.ventas),
                compras: Boolean(r.compras),
                fecha: r.fecha || null
            };
        };

        let data = [];
        const servers = getServers();
        const targetSrv = requestedSede
            ? servers.find(s => String(s.id).toLowerCase() === requestedSede || String(s.name || '').toLowerCase() === requestedSede)
            : null;

        if (targetSrv) {
            const pool = await getPool(targetSrv.id, req.sqlAuth);
            const r = await pool.request().query(query);
            data = (r.recordset || []).map(mapRow);
        } else {
            data = await aggregateUnique(req.sqlAuth, async (pool) => {
                const r = await pool.request().query(query);
                return (r.recordset || []).map(mapRow);
            }, 'tipo_imp');
        }

        data.sort((a, b) => {
            const na = /^\d+$/.test(a.tipo_imp) ? parseInt(a.tipo_imp, 10) : Number.MAX_SAFE_INTEGER;
            const nb = /^\d+$/.test(b.tipo_imp) ? parseInt(b.tipo_imp, 10) : Number.MAX_SAFE_INTEGER;
            if (na !== nb) return na - nb;
            return a.tipo_imp.localeCompare(b.tipo_imp);
        });

        res.status(200).json({ success: true, count: data.length, data });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error al consultar tasas de IVA.', error: error.message });
    }
});

// ── Estadísticas por Sede (Artículos, Clientes, Proveedores) ───────────────
router.get('/stats', async (req, res) => {
    try {
        const requestedSede = req.query.sede || req.query.sede_id || req.headers['x-branch-id'];
        let servers = getServers();
        if (requestedSede) {
            const clean = String(requestedSede).trim().toLowerCase();
            const found = servers.filter(s => 
                String(s.id).toLowerCase() === clean || 
                String(s.name || '').toLowerCase() === clean || 
                (s.profit_server_id && String(s.profit_server_id).toLowerCase() === clean)
            );
            if (found.length > 0) servers = found;
        }

        const stats = await Promise.all(servers.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                let userCount = 0;
                try {
                    const mPool = await getMasterPool(srv.id);
                    const userRes = await mPool.request().query("SELECT COUNT(*) AS total FROM MpUsuario");
                    userCount = Number(userRes.recordset[0]?.total) || 0;
                } catch (eUser) {
                    console.warn(`[STATS] No se pudo consultar MpUsuario en ${srv.name}: ${eUser.message}`);
                }

                const [artRes, cliRes, provRes, condRes] = await Promise.all([
                    pool.request().query('SELECT COUNT(*) AS total FROM saArticulo'),
                    pool.request().query('SELECT COUNT(*) AS total FROM saCliente'),
                    pool.request().query('SELECT COUNT(*) AS total FROM saProveedor'),
                    pool.request().query('SELECT COUNT(*) AS total FROM saCondicionPago')
                ]);
                return {
                    sede_id: srv.id,
                    sede_nombre: srv.name,
                    articulos: Number(artRes.recordset[0]?.total) || 0,
                    clientes: Number(cliRes.recordset[0]?.total) || 0,
                    proveedores: Number(provRes.recordset[0]?.total) || 0,
                    condiciones_pago: Number(condRes.recordset[0]?.total) || 0,
                    usuarios: userCount,
                    online: true
                };
            } catch (e) {
                return {
                    sede_id: srv.id,
                    sede_nombre: srv.name,
                    articulos: 0,
                    clientes: 0,
                    proveedores: 0,
                    condiciones_pago: 0,
                    usuarios: 0,
                    online: false,
                    error: e.message
                };
            }
        }));

        res.status(200).json({
            success: true,
            data: requestedSede ? (stats[0] || null) : stats
        });
    } catch (error) {
        console.error('[STATS ERROR]:', error);
        res.status(500).json({ success: false, message: 'Error al obtener estadísticas', error: error.message });
    }
});

module.exports = router;
