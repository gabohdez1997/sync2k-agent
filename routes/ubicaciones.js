const express = require('express');
const router = express.Router();
const { sql, getPool, getServers } = require('../db');
const { executeWrite, writeResponse, padProfit } = require('../helpers/multiSede');

/**
 * @swagger
 * tags:
 *   name: Ubicaciones
 *   description: Gestión de ubicaciones y artículos por ubicación
 */

/**
 * @swagger
 * /api/v1/ubicaciones:
 *   get:
 *     summary: Obtener listado de ubicaciones de todas las sedes
 *     tags: [Ubicaciones]
 *     parameters:
 *       - in: query
 *         name: sede
 *         schema:
 *           type: string
 *         description: ID o nombre de la sede para filtrar
 *     responses:
 *       200:
 *         description: Listado de ubicaciones obtenido exitosamente
 *       500:
 *         description: Error del servidor
 */
router.get('/', async (req, res) => {
    try {
        const requestedSede = req.query.sede || req.query.sede_id;
        const coAlma = String(req.query.co_alma || '').trim();
        let servers = getServers();
        if (requestedSede && requestedSede !== "Todas") {
            servers = servers.filter(srv => srv.id === requestedSede || srv.name === requestedSede);
        }

        if (!servers.length) return res.json({ success: true, count: 0, data: [] });

        const results = await Promise.all(servers.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const r = pool.request();
                let query = '';

                if (coAlma) {
                    r.input('co_alma', sql.Char(6), padProfit(coAlma, 6));
                    query = `
                        SELECT RTRIM(u.co_ubicacion) AS id,
                               RTRIM(u.des_ubicacion) AS descripcion,
                               RTRIM(u.co_ubicacion) AS co_ubicacion,
                               RTRIM(u.des_ubicacion) AS des_ubicacion,
                               ISNULL(agg.art_count, 0) AS art_count,
                               CAST(CASE WHEN ISNULL(agg.art_count, 0) > 0 THEN 1 ELSE 0 END AS BIT) AS in_warehouse
                        FROM saUbicacion u
                        LEFT JOIN (
                            SELECT loc_code, COUNT(DISTINCT co_art) AS art_count
                            FROM (
                                SELECT LTRIM(RTRIM(co_ubicacion)) AS loc_code, co_art
                                FROM saArtUbicacion
                                WHERE LTRIM(RTRIM(co_alma)) = LTRIM(RTRIM(@co_alma))
                                  AND NULLIF(LTRIM(RTRIM(co_ubicacion)), '') IS NOT NULL
                                UNION ALL
                                SELECT LTRIM(RTRIM(co_ubicacion2)) AS loc_code, co_art
                                FROM saArtUbicacion
                                WHERE LTRIM(RTRIM(co_alma)) = LTRIM(RTRIM(@co_alma))
                                  AND NULLIF(LTRIM(RTRIM(co_ubicacion2)), '') IS NOT NULL
                                UNION ALL
                                SELECT LTRIM(RTRIM(co_ubicacion3)) AS loc_code, co_art
                                FROM saArtUbicacion
                                WHERE LTRIM(RTRIM(co_alma)) = LTRIM(RTRIM(@co_alma))
                                  AND NULLIF(LTRIM(RTRIM(co_ubicacion3)), '') IS NOT NULL
                            ) t
                            GROUP BY loc_code
                        ) agg ON LTRIM(RTRIM(u.co_ubicacion)) = agg.loc_code
                        ORDER BY u.des_ubicacion
                    `;
                } else {
                    query = `
                        SELECT RTRIM(co_ubicacion) AS id, RTRIM(des_ubicacion) AS descripcion,
                               RTRIM(co_ubicacion) AS co_ubicacion, RTRIM(des_ubicacion) AS des_ubicacion
                        FROM saUbicacion
                        ORDER BY des_ubicacion
                    `;
                }
                
                const dbRes = await r.query(query);
                return dbRes.recordset.map(u => ({ ...u, sede_id: srv.id, sede_nombre: srv.name }));
            } catch (e) {
                console.error(`[GET /ubicaciones] Error en sede ${srv.id}:`, e.message);
                return [];
            }
        }));

        const combined = [].concat(...results);
        res.json({ success: true, count: combined.length, data: combined });
    } catch (e) {
        res.status(500).json({ success: false, error: e.message });
    }
});

/**
 * @swagger
 * /api/v1/ubicaciones/{id}/articulos:
 *   get:
 *     summary: Obtener artículos asociados a una ubicación específica
 *     tags: [Ubicaciones]
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema:
 *           type: string
 *         description: ID de la ubicación
 *       - in: query
 *         name: sede
 *         schema:
 *           type: string
 *         description: ID o nombre de la sede para filtrar
 *     responses:
 *       200:
 *         description: Listado de artículos en la ubicación
 *       500:
 *         description: Error del servidor
 */
router.get('/:id/articulos', async (req, res) => {
    try {
        const { id } = req.params;
        const requestedSede = req.query.sede || req.query.sede_id;

        let servers = getServers();
        if (requestedSede && requestedSede !== "Todas") {
            servers = servers.filter(srv => srv.id === requestedSede || srv.name === requestedSede);
        }

        if (!servers.length) return res.json({ success: true, count: 0, data: [] });

        const results = await Promise.all(servers.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const query = `
                    SELECT RTRIM(a.co_art) AS co_art, RTRIM(a.art_des) AS descripcion,
                           RTRIM(a.modelo) AS modelo, RTRIM(a.ref) AS referencia,
                           RTRIM(au.co_ubicacion) AS ubicacion1,
                           RTRIM(au.co_ubicacion2) AS ubicacion2,
                           RTRIM(au.co_ubicacion3) AS ubicacion3
                    FROM saArtUbicacion au
                    INNER JOIN saArticulo a ON au.co_art = a.co_art
                    WHERE a.anulado = 0 AND
                    (LTRIM(RTRIM(au.co_ubicacion)) = @id OR LTRIM(RTRIM(au.co_ubicacion2)) = @id OR LTRIM(RTRIM(au.co_ubicacion3)) = @id)
                `;
                const r = pool.request();
                r.input('id', sql.VarChar, id);
                const dbRes = await r.query(query);
                return dbRes.recordset.map(a => ({ ...a, sede_id: srv.id, sede_nombre: srv.name }));
            } catch (e) {
                console.error(`[GET /ubicaciones/${id}/articulos] Error en sede ${srv.id}:`, e.message);
                return [];
            }
        }));

        const combined = [].concat(...results);
        res.json({ success: true, count: combined.length, data: combined });
    } catch (e) {
        res.status(500).json({ success: false, error: e.message });
    }
});

/**
 * @swagger
 * /api/v1/ubicaciones:
 *   post:
 *     summary: Crear una nueva ubicación
 *     tags: [Ubicaciones]
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [id, descripcion]
 *             properties:
 *               id:
 *                 type: string
 *                 description: Código de la ubicación (máx 6 chars)
 *               descripcion:
 *                 type: string
 *                 description: Nombre descriptivo
 *               sede:
 *                 type: string
 *                 description: ID de la sede donde crearla
 *     responses:
 *       200:
 *         description: Ubicación creada exitosamente
 *       400:
 *         description: Datos faltantes o inválidos
 *       500:
 *         description: Error del servidor
 */
router.post('/', async (req, res) => {
    try {
        const data = req.body;
        if (!data.id || !data.descripcion) {
            return res.status(400).json({ success: false, message: 'Faltan campos id, descripcion' });
        }

        const requestedSede = data.sede || data.sede_id || req.query.sede || req.query.sede_id || null;
        const outcome = await executeWrite(requestedSede, req.sqlAuth, async (pool) => {
            const check = await pool.request().input('id', sql.VarChar, data.id).query('SELECT 1 FROM saUbicacion WHERE LTRIM(RTRIM(co_ubicacion)) = LTRIM(RTRIM(@id))');
            if (check.recordset.length > 0) throw new Error('La ubicación ya existe.');

            const r = new sql.Request(pool);
            r.input('sCo_Ubicacion', sql.Char(6), padProfit(data.id, 6));
            r.input('sDes_Ubicacion', sql.VarChar(60), data.descripcion);
            r.input('sCo_Us_In', sql.Char(6), padProfit('999', 6));
            r.input('sCo_Sucu_In', sql.Char(6), padProfit(data.co_sucu || data.sucursal || req.query.co_sucu || '01', 6));
            r.input('sMaquina', sql.VarChar(60), 'SYNC2K');
            r.input('sRevisado', sql.Char(1), '0');
            r.input('sTrasnfe', sql.Char(1), '0');
            
            try {
                await r.execute('pInsertarUbicacion');
            } catch (pErr) {
                await pool.request()
                    .input('co', sql.Char(6), padProfit(data.id, 6))
                    .input('des', sql.VarChar(60), data.descripcion)
                    .input('sucu', sql.Char(6), padProfit(data.co_sucu || data.sucursal || req.query.co_sucu || '01', 6))
                    .query('INSERT INTO saUbicacion (co_ubicacion, des_ubicacion, co_us_in, fe_us_in, co_sucu_in) VALUES (@co, @des, \'999   \', GETDATE(), @sucu)');
            }
        });

        return writeResponse(res, outcome, `Sede especificada no encontrada.`);
    } catch (e) {
        res.status(500).json({ success: false, error: e.message });
    }
});

/**
 * @swagger
 * /api/v1/ubicaciones/{id}:
 *   put:
 *     summary: Actualizar una ubicación existente
 *     tags: [Ubicaciones]
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema:
 *           type: string
 *         description: ID de la ubicación a modificar
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [descripcion]
 *             properties:
 *               descripcion:
 *                 type: string
 *               sede:
 *                 type: string
 *     responses:
 *       200:
 *         description: Ubicación actualizada
 *       404:
 *         description: Ubicación no encontrada
 *       500:
 *         description: Error del servidor
 */
router.put('/:id', async (req, res) => {
    try {
        const id = req.params.id;
        const data = req.body;

        const requestedSede = data.sede || data.sede_id || req.query.sede || req.query.sede_id || null;
        const outcome = await executeWrite(requestedSede, req.sqlAuth, async (pool) => {
            const r = new sql.Request(pool);
            r.input('id', sql.VarChar, id);
            r.input('des', sql.VarChar(60), data.descripcion);
            r.input('sucu', sql.Char(6), padProfit(data.co_sucu || data.sucursal || req.query.co_sucu || '01', 6));
            
            const check = await r.query('SELECT 1 FROM saUbicacion WHERE LTRIM(RTRIM(co_ubicacion)) = LTRIM(RTRIM(@id))');
            if (check.recordset.length === 0) throw new Error('Ubicación no existe.');
            
            await r.query('UPDATE saUbicacion SET des_ubicacion = @des, co_sucu_mo = @sucu, fe_us_mo = GETDATE(), co_us_mo = \'999   \' WHERE LTRIM(RTRIM(co_ubicacion)) = LTRIM(RTRIM(@id))');
        });

        return writeResponse(res, outcome, `Sede especificada no encontrada.`);
    } catch (e) {
        res.status(500).json({ success: false, error: e.message });
    }
});

/**
 * @swagger
 * /api/v1/ubicaciones/{id}:
 *   delete:
 *     summary: Eliminar una ubicación existente (si no está asignada a artículos)
 *     tags: [Ubicaciones]
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema:
 *           type: string
 *         description: ID de la ubicación a eliminar
 *       - in: query
 *         name: sede
 *         schema:
 *           type: string
 *         description: ID o nombre de la sede
 *     responses:
 *       200:
 *         description: Ubicación eliminada
 *       400:
 *         description: Falta el código de ubicación
 *       500:
 *         description: Error del servidor
 */
router.delete('/:id', async (req, res) => {
    try {
        const id = String(req.params.id || '').trim();
        if (!id) {
            return res.status(400).json({ success: false, message: 'Falta el código de ubicación.' });
        }

        const requestedSede = req.query.sede || req.query.sede_id || req.body?.sede || req.body?.sede_id || null;
        const outcome = await executeWrite(requestedSede, req.sqlAuth, async (pool) => {
            const check = await pool.request()
                .input('id', sql.VarChar, id)
                .query('SELECT 1 FROM saUbicacion WHERE LTRIM(RTRIM(co_ubicacion)) = LTRIM(RTRIM(@id))');
            if (check.recordset.length === 0) {
                throw new Error('La ubicación no existe.');
            }

            const refs = await pool.request()
                .input('id', sql.VarChar, id)
                .query(`
                    SELECT COUNT(DISTINCT co_art) AS total FROM (
                        SELECT co_art FROM saArtUbicacion
                        WHERE LTRIM(RTRIM(co_ubicacion)) = LTRIM(RTRIM(@id))
                           OR LTRIM(RTRIM(co_ubicacion2)) = LTRIM(RTRIM(@id))
                           OR LTRIM(RTRIM(co_ubicacion3)) = LTRIM(RTRIM(@id))
                        UNION
                        SELECT co_art FROM saArticulo
                        WHERE LTRIM(RTRIM(co_ubicacion)) = LTRIM(RTRIM(@id))
                    ) t
                `);
            const total = Number(refs.recordset[0]?.total || 0);
            if (total > 0) {
                throw new Error(`No se puede eliminar la ubicación ${id} porque está asignada a ${total} artículo(s).`);
            }

            try {
                await pool.request()
                    .input('id', sql.VarChar, id)
                    .query('DELETE FROM saUbicacion WHERE LTRIM(RTRIM(co_ubicacion)) = LTRIM(RTRIM(@id))');
            } catch (delErr) {
                const msg = String(delErr?.message || '');
                if (delErr?.number === 547 || msg.includes('REFERENCE constraint')) {
                    throw new Error(`No se puede eliminar la ubicación ${id} porque tiene registros asociados en Profit Plus.`);
                }
                throw delErr;
            }
        });

        return writeResponse(res, outcome, `Sede especificada no encontrada.`);
    } catch (e) {
        res.status(500).json({ success: false, error: e.message });
    }
});

module.exports = router;
