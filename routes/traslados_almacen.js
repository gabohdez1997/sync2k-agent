const express = require('express');
const router = express.Router();
const { sql, getPool, pgPool, getServers } = require('../db');
const { getProximoConsecutivo } = require('../helpers/consecutivos');

function padProfit(str, length) {
    if (!str) return ' '.repeat(length);
    const s = String(str).trim().substring(0, length);
    return s.padEnd(length, ' ');
}

async function resolvePool(req) {
    const servers = getServers();
    const requested = req.query?.sede || req.query?.branch_id || req.body?.branch_id;
    let srv = null;
    if (requested && requested !== 'all' && requested !== 'Todas') {
        srv = servers.find(s => s.id === requested || s.name === requested);
    }
    const targetId = srv ? srv.id : (requested && requested !== 'all' ? requested : servers[0]?.id);
    if (!targetId) {
        throw new Error('No hay sede disponible para consultar traslados entre almacenes.');
    }
    return getPool(targetId, req.sqlAuth);
}

/**
 * Resuelve la sucursal de auditoría (saSucursal / profit_branch_codes) y el usuario Profit.
 */
async function resolveAuditBranchAndUser(pool, data, req, isUpdate = false) {
    let sucuCode = null;
    let rawSucu = isUpdate
        ? (data?.co_sucu_mo || data?.co_sucu_in || data?.sucu_code)
        : (data?.co_sucu_in || data?.co_sucu_mo || data?.sucu_code);
    if (Array.isArray(rawSucu)) rawSucu = rawSucu[0];
    if (rawSucu && typeof rawSucu === 'string' && rawSucu.trim()) {
        sucuCode = rawSucu.trim().split(',')[0].trim();
    }

    if (!sucuCode && data?.branch_id && pgPool) {
        try {
            const { rows } = await pgPool.query('SELECT profit_branch_codes FROM branches WHERE id = $1', [data.branch_id]);
            if (rows.length > 0 && rows[0].profit_branch_codes) {
                let codes = rows[0].profit_branch_codes;
                if (typeof codes === 'string') {
                    try { codes = JSON.parse(codes); } catch (e) { codes = [codes]; }
                }
                if (Array.isArray(codes) && codes.length > 0) {
                    const defObj = codes.find(c => c && typeof c === 'object' && (c.is_default || c.isDefault));
                    if (defObj && defObj.code) {
                        sucuCode = String(defObj.code).trim();
                    } else {
                        const first = codes[0];
                        sucuCode = String(typeof first === 'object' ? (first.code || first.co_sucu || '01') : first).trim();
                    }
                } else if (typeof codes === 'string') {
                    sucuCode = codes.trim();
                }
            }
        } catch (ePg) {
            console.warn('[TRASLADOS ALMACEN] Falló consulta de profit_branch_codes en PG:', ePg.message);
        }
    }

    try {
        if (sucuCode) {
            const sucuCheck = await pool.request()
                .input('suc', sql.Char(6), padProfit(sucuCode, 6))
                .query('SELECT TOP 1 co_sucur FROM saSucursal WHERE LTRIM(RTRIM(co_sucur)) = LTRIM(RTRIM(@suc))');
            sucuCode = (sucuCheck.recordset && sucuCheck.recordset.length > 0)
                ? sucuCheck.recordset[0].co_sucur.trim()
                : null;
        }
        if (!sucuCode) {
            const defSuc = await pool.request().query('SELECT TOP 1 co_sucur FROM saSucursal ORDER BY fe_us_in ASC');
            if (defSuc.recordset && defSuc.recordset.length > 0 && defSuc.recordset[0].co_sucur) {
                sucuCode = defSuc.recordset[0].co_sucur.trim();
            }
        }
    } catch (eAuditCheck) {
        console.warn('[TRASLADOS ALMACEN] Falló verificación de sucursal en Profit:', eAuditCheck.message);
    }

    if (!sucuCode) sucuCode = '01';

    const rawUser = isUpdate
        ? (data?.co_us_mo || data?.co_us_in || data?.profit_user || req.profitUser || req.sqlAuth?.user || 'PROFIT')
        : (data?.co_us_in || data?.co_us_mo || data?.profit_user || req.profitUser || req.sqlAuth?.user || 'PROFIT');
    const auditUser = String(rawUser).trim().substring(0, 6).toUpperCase() || 'PROFIT';

    return { sucuCode, auditUser };
}

/**
 * Resuelve moneda y tasa de cambio BCV según configuración de Profit Plus.
 */
async function resolveCurrencyAndRate(pool, data, fallbackHeader = null) {
    let bsCode = 'BS';
    let usdCode = 'USD';
    let tasaDia = 1.0;

    try {
        const [resEmp, resMon] = await Promise.all([
            pool.request().query('SELECT TOP 1 RTRIM(g_moneda) AS g_moneda FROM par_emp'),
            pool.request().query(`
                SELECT TOP 1 RTRIM(co_mone) AS co_mone, tasa_v
                FROM saMoneda
                WHERE LTRIM(RTRIM(co_mone)) IN ('USD', 'US$', 'DOL', '$', 'US')
                   OR mone_des LIKE '%Dolar%'
            `)
        ]);
        if (resEmp.recordset?.[0]?.g_moneda) bsCode = resEmp.recordset[0].g_moneda.trim();
        if (resMon.recordset?.[0]?.co_mone) usdCode = resMon.recordset[0].co_mone.trim();

        const reqMone = String(data?.co_mone || fallbackHeader?.co_mone || '').trim().toUpperCase();
        if (reqMone === bsCode.toUpperCase() || reqMone === 'BS' || reqMone === 'VES') {
            return { coMone: bsCode, tasaDia: 1.0 };
        }

        const resTasa = await pool.request()
            .input('co_mone_check', sql.Char(6), padProfit(usdCode, 6))
            .query(`
                SELECT TOP 1 tasa_v
                FROM saTasa
                WHERE LTRIM(RTRIM(co_mone)) IN ('USD', 'US$', 'DOL', '$', 'US')
                   OR LTRIM(RTRIM(co_mone)) = LTRIM(RTRIM(@co_mone_check))
                ORDER BY fecha DESC
            `);
        if (resTasa.recordset?.[0]?.tasa_v && Number(resTasa.recordset[0].tasa_v) > 0) {
            tasaDia = Number(resTasa.recordset[0].tasa_v);
        } else if (resMon.recordset?.[0]?.tasa_v && Number(resMon.recordset[0].tasa_v) > 0) {
            tasaDia = Number(resMon.recordset[0].tasa_v);
        }

        if (data?.tasa && Number(data.tasa) > 0) {
            tasaDia = Number(data.tasa);
        }
        const finalMone = reqMone ? String(data?.co_mone || fallbackHeader?.co_mone).trim() : usdCode;
        return { coMone: finalMone, tasaDia };
    } catch (eTasa) {
        console.warn('[TRASLADOS ALMACEN] Error al consultar moneda/tasa:', eTasa.message);
        return { coMone: String(data?.co_mone || usdCode).trim() || usdCode, tasaDia };
    }
}

/**
 * Devuelve los almacenes normales (alm_temp = 0) y el almacén temporal en tránsito (alm_temp = 1).
 */
async function resolveAlmacenesInfo(pool) {
    const res = await pool.request().query(`
        SELECT RTRIM(co_alma) AS co_alma,
               RTRIM(des_alma) AS des_alma,
               ISNULL(alm_temp, 0) AS alm_temp,
               RTRIM(ISNULL(co_sucur, '')) AS co_sucur
        FROM saAlmacen
        ORDER BY alm_temp ASC, co_alma ASC
    `);
    const rows = res.recordset || [];
    const normal = rows.filter(r => !r.alm_temp);
    const temporal = rows.find(r => Boolean(r.alm_temp)) || {
        co_alma: '999',
        des_alma: 'TEMPORAL',
        alm_temp: true,
        co_sucur: '01'
    };
    return { normal, temporal, all: rows };
}

/**
 * Resuelve la unidad válida para el artículo dentro de saArtUnidad.
 */
async function resolveUnidadArticulo(pool, coArt, requestedUni, auditUser, sucuCode) {
    const cleanArt = String(coArt || '').trim();
    const reqUni = String(requestedUni || '').trim();

    if (reqUni) {
        try {
            const artUniCheck = await pool.request()
                .input('art', sql.Char(30), padProfit(cleanArt, 30))
                .input('uni', sql.Char(6), padProfit(reqUni, 6))
                .query('SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saArtUnidad WHERE LTRIM(RTRIM(co_art)) = LTRIM(RTRIM(@art)) AND LTRIM(RTRIM(co_uni)) = LTRIM(RTRIM(@uni))');
            if (artUniCheck.recordset?.length > 0 && artUniCheck.recordset[0].co_uni) {
                return artUniCheck.recordset[0].co_uni.trim();
            }

            const desUniCheck = await pool.request()
                .input('des', sql.VarChar(60), reqUni)
                .query('SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saUnidad WHERE LTRIM(RTRIM(des_uni)) = LTRIM(RTRIM(@des)) OR LTRIM(RTRIM(co_uni)) = LTRIM(RTRIM(@des))');
            if (desUniCheck.recordset?.length > 0 && desUniCheck.recordset[0].co_uni) {
                const codeFromDes = desUniCheck.recordset[0].co_uni.trim();
                const checkWithCode = await pool.request()
                    .input('art', sql.Char(30), padProfit(cleanArt, 30))
                    .input('uni', sql.Char(6), padProfit(codeFromDes, 6))
                    .query('SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saArtUnidad WHERE LTRIM(RTRIM(co_art)) = LTRIM(RTRIM(@art)) AND LTRIM(RTRIM(co_uni)) = LTRIM(RTRIM(@uni))');
                if (checkWithCode.recordset?.length > 0 && checkWithCode.recordset[0].co_uni) {
                    return checkWithCode.recordset[0].co_uni.trim();
                }
            }
        } catch (e) {}
    }

    try {
        const artUniRes = await pool.request()
            .input('art', sql.Char(30), padProfit(cleanArt, 30))
            .query('SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saArtUnidad WHERE LTRIM(RTRIM(co_art)) = LTRIM(RTRIM(@art)) ORDER BY uni_principal DESC');
        if (artUniRes.recordset?.length > 0 && artUniRes.recordset[0].co_uni) {
            return artUniRes.recordset[0].co_uni.trim();
        }
    } catch (e) {}

    let targetUni = '01';
    try {
        const defUniRes = await pool.request().query("SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saUnidad ORDER BY CASE WHEN RTRIM(co_uni) = '01' THEN 0 WHEN RTRIM(co_uni) = 'UND' THEN 1 ELSE 2 END, co_uni");
        if (defUniRes.recordset?.length > 0 && defUniRes.recordset[0].co_uni) {
            targetUni = defUniRes.recordset[0].co_uni.trim();
        }
    } catch (e) {}

    try {
        await pool.request()
            .input('art', sql.Char(30), padProfit(cleanArt, 30))
            .input('uni', sql.Char(6), padProfit(targetUni, 6))
            .input('user', sql.Char(6), padProfit(auditUser || 'PROFIT', 6))
            .input('sucu', sql.Char(6), padProfit(sucuCode || '01', 6))
            .query(`
                IF NOT EXISTS (SELECT 1 FROM saArtUnidad WHERE LTRIM(RTRIM(co_art)) = LTRIM(RTRIM(@art)) AND LTRIM(RTRIM(co_uni)) = LTRIM(RTRIM(@uni)))
                BEGIN
                    INSERT INTO saArtUnidad (
                        co_art, co_uni, relacion, equivalencia, uso_venta, uso_compra,
                        uni_principal, uso_principal, uni_secundaria, uso_secundaria,
                        uso_numDecimales, num_decimales,
                        co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                    ) VALUES (
                        @art, @uni, 0, 1.00000, 1, 1,
                        1, 1, 0, 0,
                        0, 0,
                        @user, @sucu, GETDATE(), @user, @sucu, GETDATE(), NEWID()
                    )
                END
            `);
    } catch (eInsert) {}

    return targetUni;
}

/**
 * Valida dentro de la transacción que los renglones no excedan el stock disponible (ACT - COM) en alm_orig.
 * Exenta artículos de tipo 'S' (Servicios).
 */
async function validateOriginStockInTransaction(transaction, almOrig, lines) {
    const totalsByArt = new Map();
    for (const line of lines) {
        const qty = Math.abs(Number(line.qty || line.total_art || 0));
        if (qty <= 0) continue;
        const art = String(line.coArtClean || line.co_art || '').trim().toUpperCase();
        if (!totalsByArt.has(art)) {
            totalsByArt.set(art, { co_art: art, art_des: line.artDes || line.art_des || art, qty: 0 });
        }
        totalsByArt.get(art).qty += qty;
    }

    const checks = Array.from(totalsByArt.values());
    if (checks.length === 0) return new Set();

    const req = new sql.Request(transaction);
    req.input('alm', sql.Char(6), padProfit(almOrig, 6));
    const placeholders = checks.map((c, idx) => {
        const p = `stk_art_${idx}`;
        req.input(p, sql.Char(30), padProfit(c.co_art, 30));
        return `@${p}`;
    }).join(', ');

    const res = await req.query(`
        SELECT
            LTRIM(RTRIM(a.co_art)) AS co_art,
            LTRIM(RTRIM(a.art_des)) AS art_des,
            LTRIM(RTRIM(a.tipo)) AS tipo_art,
            ISNULL(SUM(CASE WHEN LTRIM(RTRIM(s.tipo)) = 'ACT' AND LTRIM(RTRIM(s.co_alma)) = LTRIM(RTRIM(@alm)) THEN s.stock ELSE 0 END), 0) -
            ISNULL(SUM(CASE WHEN LTRIM(RTRIM(s.tipo)) = 'COM' AND LTRIM(RTRIM(s.co_alma)) = LTRIM(RTRIM(@alm)) THEN s.stock ELSE 0 END), 0) AS stock_disponible
        FROM saArticulo a
        LEFT JOIN saStockAlmacen s ON a.co_art = s.co_art
        WHERE a.co_art IN (${placeholders})
        GROUP BY a.co_art, a.art_des, a.tipo
    `);

    const stockMap = new Map();
    const serviceArts = new Set();
    for (const row of (res.recordset || [])) {
        const art = String(row.co_art || '').trim().toUpperCase();
        const tipo = String(row.tipo_art || '').trim().toUpperCase();
        if (tipo === 'S') serviceArts.add(art);
        stockMap.set(art, {
            art_des: String(row.art_des || art).trim(),
            disponible: Number(row.stock_disponible || 0)
        });
    }

    const errors = [];
    for (const chk of checks) {
        if (serviceArts.has(chk.co_art)) continue;
        const info = stockMap.get(chk.co_art);
        const disponible = info ? info.disponible : 0;
        if (disponible + 0.0001 < chk.qty) {
            const label = info?.art_des || chk.art_des;
            errors.push(`"${label}" (${chk.co_art}) en almacén origen "${almOrig}": disponible ${disponible.toFixed(2)}, solicitado ${chk.qty.toFixed(2)}.`);
        }
    }

    if (errors.length > 0) {
        throw new Error(`Stock insuficiente en almacén origen ${almOrig}: ${errors.join(' | ')}`);
    }

    return serviceArts;
}

/**
 * Actualiza saStockAlmacen (tipo 'ACT') para un almacén y artículo.
 */
async function adjustWarehouseStock(transaction, coArt, coAlma, delta, serviceArts = null) {
    const cleanArt = String(coArt || '').trim().toUpperCase();
    if (serviceArts && serviceArts.has(cleanArt)) return;

    await transaction.request()
        .input('co_art', sql.Char(30), padProfit(coArt, 30))
        .input('co_alma', sql.Char(6), padProfit(coAlma, 6))
        .input('delta', sql.Decimal(18, 5), delta)
        .query(`
            UPDATE saStockAlmacen
            SET stock = stock + @delta
            WHERE co_art = @co_art AND co_alma = @co_alma AND LTRIM(RTRIM(tipo)) = 'ACT';

            IF @@ROWCOUNT = 0
            BEGIN
                INSERT INTO saStockAlmacen (co_art, co_alma, tipo, stock)
                VALUES (@co_art, @co_alma, 'ACT', CASE WHEN @delta < 0 THEN 0 ELSE @delta END);
            END
        `);
}

async function insertPistaSafe(transaction, { user, sucu, tabla, rowguid, tipoOp, campos }) {
    try {
        if (!rowguid) return;
        await transaction.request()
            .input('sUsuario_Id', sql.Char(6), padProfit(user, 6))
            .input('sCo_Sucu', sql.Char(6), padProfit(sucu, 6))
            .input('sTablaOri', sql.VarChar(30), tabla)
            .input('rowguidOri', sql.UniqueIdentifier, rowguid)
            .input('sTipo_Op', sql.Char(1), tipoOp)
            .input('sMaquina', sql.VarChar(60), 'SYNC2K')
            .input('sCampos', sql.VarChar(250), padProfit(campos, 20))
            .query(`
                IF OBJECT_ID('dbo.pInsertarPista', 'P') IS NOT NULL
                BEGIN
                    EXEC dbo.pInsertarPista
                        @sUsuario_Id = @sUsuario_Id,
                        @dtFecha = GETDATE(),
                        @sCo_Sucu = @sCo_Sucu,
                        @sTablaOri = @sTablaOri,
                        @rowguidOri = @rowguidOri,
                        @sTipo_Op = @sTipo_Op,
                        @sMaquina = @sMaquina,
                        @sCampos = @sCampos;
                END
            `);
    } catch (e) {
        console.warn(`[TRASLADOS ALMACEN] Pista (${tipoOp}) no insertada (no crítico):`, e.message);
    }
}

async function rebuildTrasladoCostosSafe(transaction, trasNum) {
    try {
        await transaction.request()
            .input('tras_num', sql.Char(20), padProfit(trasNum, 20))
            .query(`
                IF OBJECT_ID('dbo.pCostosEntradaSalidaReconstruir', 'P') IS NOT NULL
                BEGIN
                    EXEC dbo.pCostosEntradaSalidaReconstruir @sCodigoDoc = @tras_num, @sTipoDoc = 'TRAS';
                END
            `);
    } catch (e) {
        console.warn(`[TRASLADOS ALMACEN] Reconstrucción de costos no completada para ${trasNum} (no crítico):`, e.message);
    }
}

/**
 * Resuelve descripción y costo unitario por defecto (último costo real de compra en USD,
 * o respaldo calculado con Precio de Venta 1 / (1 + Margen 1 / 100)) convertido a la moneda del traslado.
 */
async function resolveDefaultArticleCosts(pool, artCodes, coMone, tasaDia) {
    const artInfoMap = new Map();
    if (!Array.isArray(artCodes) || artCodes.length === 0) return artInfoMap;

    const bindArts = (request, prefix) => {
        return artCodes.map((c, idx) => {
            const param = `${prefix}_${idx}`;
            request.input(param, sql.Char(30), padProfit(c, 30));
            return `@${param}`;
        }).join(', ');
    };

    const artReq = pool.request();
    const costReq = pool.request();
    const priceReq = pool.request();

    const artPh = bindArts(artReq, 'art');
    const costPh = bindArts(costReq, 'cost');
    const pricePh = bindArts(priceReq, 'price');

    const [artRes, costRes, priceRes] = await Promise.all([
        artReq.query(`
            SELECT LTRIM(RTRIM(co_art)) AS co_art,
                   LTRIM(RTRIM(art_des)) AS art_des
            FROM saArticulo
            WHERE co_art IN (${artPh})
        `),
        costReq.query(`
            SELECT r.co_art, r.cost_unit_om, r.cost_unit
            FROM (
                SELECT LTRIM(RTRIM(fr.co_art)) AS co_art,
                       CASE
                           WHEN LTRIM(RTRIM(fn.co_mone)) IN ('BS', 'VES')
                               THEN (fr.cost_unit / NULLIF((SELECT TOP 1 tasa_v FROM saTasa WHERE (co_mone LIKE 'US%') AND fecha <= fn.fec_emis ORDER BY fecha DESC), 0))
                           ELSE fr.cost_unit_om
                       END AS cost_unit_om,
                       fr.cost_unit,
                       ROW_NUMBER() OVER(PARTITION BY fr.co_art ORDER BY fn.fec_emis DESC, fn.fe_us_in DESC) AS rn
                FROM saFacturaCompraReng fr
                INNER JOIN saFacturaCompra fn ON fr.doc_num = fn.doc_num
                WHERE fr.co_art IN (${costPh}) AND fn.anulado = 0
            ) r
            WHERE r.rn = 1
        `).catch(err => {
            console.warn('[TRASLADOS ALMACEN] Error consultando último costo real:', err.message);
            return { recordset: [] };
        }),
        priceReq.query(`
            SELECT p.co_art, p.precio, p.co_mone, ISNULL(m.monto_min, 0) AS margen
            FROM (
                SELECT LTRIM(RTRIM(ap.co_art)) AS co_art,
                       ap.co_art AS raw_co_art,
                       ap.co_precio,
                       ap.monto AS precio,
                       LTRIM(RTRIM(ap.co_mone)) AS co_mone,
                       ROW_NUMBER() OVER(PARTITION BY ap.co_art ORDER BY ap.desde DESC) AS rn
                FROM saArtPrecio ap
                WHERE ap.co_art IN (${pricePh})
                  AND LTRIM(RTRIM(ap.co_precio)) IN ('01', '1')
                  AND ap.Inactivo = 0
                  AND GETDATE() >= ap.desde
                  AND (ap.hasta IS NULL OR GETDATE() <= ap.hasta)
            ) p
            LEFT JOIN saArtMargen m
              ON m.co_art = p.raw_co_art
             AND LTRIM(RTRIM(m.co_precio)) IN ('01', '1')
            WHERE p.rn = 1
        `).catch(err => {
            console.warn('[TRASLADOS ALMACEN] Error consultando precio/margen 1:', err.message);
            return { recordset: [] };
        })
    ]);

    const costMap = new Map();
    for (const r of (costRes.recordset || [])) {
        const key = String(r.co_art || '').trim().toUpperCase();
        if (key) costMap.set(key, Number(r.cost_unit_om || 0));
    }

    const precio1Map = new Map();
    for (const r of (priceRes.recordset || [])) {
        const key = String(r.co_art || '').trim().toUpperCase();
        if (key && !precio1Map.has(key)) {
            precio1Map.set(key, {
                precio: Number(r.precio || 0),
                co_mone: String(r.co_mone || 'USD').trim().toUpperCase(),
                margen: Number(r.margen || 0)
            });
        }
    }

    const upperMone = String(coMone || 'USD').trim().toUpperCase();
    const isBs = upperMone === 'BS' || upperMone === 'VES';
    const rate = Number(tasaDia || 1) > 0 ? Number(tasaDia) : 1;

    for (const r of (artRes.recordset || [])) {
        const key = String(r.co_art || '').trim().toUpperCase();
        if (!key) continue;

        const realUsd = Number(costMap.get(key) || 0);
        let costUsd = 0;

        if (realUsd > 0) {
            costUsd = realUsd;
        } else {
            const p1Info = precio1Map.get(key);
            const p1 = Number(p1Info?.precio || 0);
            const m1 = Number(p1Info?.margen || 0);
            const p1Mone = String(p1Info?.co_mone || 'USD').trim().toUpperCase();

            if (p1 > 0) {
                const p1Usd = (p1Mone === 'BS' || p1Mone === 'VES') && rate > 1 ? (p1 / rate) : p1;
                costUsd = m1 > 0 ? (p1Usd / (1 + (m1 / 100))) : 0;
            }
        }

        const defaultCost = isBs ? (costUsd * rate) : costUsd;
        artInfoMap.set(key, {
            art_des: String(r.art_des || '').trim(),
            defaultCost: Number(defaultCost.toFixed(5))
        });
    }

    return artInfoMap;
}

// ────────────────────────────────────────────────────────────────────────────
// GET /api/v1/traslados-almacen/almacenes
// ────────────────────────────────────────────────────────────────────────────
router.get('/almacenes', async (req, res) => {
    try {
        const pool = await resolvePool(req);
        const { normal, temporal } = await resolveAlmacenesInfo(pool);
        return res.status(200).json({
            success: true,
            data: normal,
            temporal
        });
    } catch (error) {
        console.error('[TRASLADOS ALMACEN /almacenes ERROR]:', error.message);
        return res.status(500).json({ success: false, message: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// GET /api/v1/traslados-almacen
// ────────────────────────────────────────────────────────────────────────────
router.get('/', async (req, res) => {
    try {
        const pool = await resolvePool(req);
        const page = Math.max(1, parseInt(req.query.page, 10) || 1);
        const limit = Math.min(100, Math.max(1, parseInt(req.query.limit, 10) || 20));
        const offset = (page - 1) * limit;

        const search = String(req.query.search || '').trim();
        const estado = String(req.query.estado || 'ALL').trim().toUpperCase();
        const fechaDesde = String(req.query.fecha_desde || '').trim();
        const fechaHasta = String(req.query.fecha_hasta || '').trim();
        const coUsIn = String(req.query.co_us_in || '').trim();

        const bindBaseParams = (request) => {
            const whereClauses = ['1=1'];
            if (search) {
                request.input('search', sql.VarChar(120), `%${search}%`);
                whereClauses.push(`(
                    t.tras_num LIKE @search
                    OR ISNULL(t.motivo_glo, '') LIKE @search
                    OR t.co_us_in LIKE @search
                    OR t.alm_orig LIKE @search
                    OR t.alm_dest LIKE @search
                    OR EXISTS (
                        SELECT 1 FROM saTrasladoReng rx
                        LEFT JOIN saArticulo ax ON rx.co_art = ax.co_art
                        WHERE rx.tras_num = t.tras_num
                          AND (rx.co_art LIKE @search OR ISNULL(ax.art_des, '') LIKE @search)
                    )
                )`);
            }
            if (fechaDesde) {
                request.input('fecha_desde', sql.SmallDateTime, `${fechaDesde} 00:00:00`);
                whereClauses.push('t.fecha >= @fecha_desde');
            }
            if (fechaHasta) {
                request.input('fecha_hasta', sql.SmallDateTime, fechaHasta.includes(':') ? fechaHasta : `${fechaHasta} 23:59:59`);
                whereClauses.push('t.fecha <= @fecha_hasta');
            }
            if (coUsIn) {
                request.input('co_us_in', sql.VarChar(10), coUsIn);
                whereClauses.push('UPPER(LTRIM(RTRIM(t.co_us_in))) = UPPER(LTRIM(RTRIM(@co_us_in)))');
            }
            return whereClauses.join(' AND ');
        };

        const reqData = pool.request();
        const baseWhereData = bindBaseParams(reqData);
        const listFilters = [];
        if (estado === 'PENDING') {
            listFilters.push('anulado = 0 AND confirma = 0');
        } else if (estado === 'CONFIRMED') {
            listFilters.push('anulado = 0 AND confirma = 1');
        } else if (estado === 'VOIDED') {
            listFilters.push('anulado = 1');
        }
        const listWhere = listFilters.length ? listFilters.join(' AND ') : '1=1';

        const reqMetrics = pool.request();
        const baseWhereMetrics = bindBaseParams(reqMetrics);

        const ctePrefix = (baseWhere) => `
            WITH TrasSummary AS (
                SELECT
                    RTRIM(t.tras_num) AS tras_num,
                    RTRIM(ISNULL(t.motivo_glo, '')) AS motivo_glo,
                    t.fecha,
                    t.tasa,
                    RTRIM(t.co_mone) AS co_mone,
                    RTRIM(t.alm_orig) AS alm_orig,
                    RTRIM(ISNULL(ao.des_alma, t.alm_orig)) AS des_orig,
                    RTRIM(t.alm_tmp) AS alm_tmp,
                    RTRIM(ISNULL(atmp.des_alma, t.alm_tmp)) AS des_tmp,
                    RTRIM(ISNULL(t.alm_dest, '')) AS alm_dest,
                    RTRIM(ISNULL(ad.des_alma, ISNULL(t.alm_dest, ''))) AS des_dest,
                    t.confirma,
                    t.fec_sal,
                    t.fec_conf,
                    t.anulado,
                    RTRIM(t.co_us_in) AS co_us_in,
                    RTRIM(ISNULL(t.co_sucu_in, '')) AS co_sucu_in,
                    t.fe_us_in,
                    RTRIM(ISNULL(t.co_us_mo, '')) AS co_us_mo,
                    t.fe_us_mo,
                    COUNT(r.reng_num) AS renglones_count,
                    ISNULL(SUM(r.total_art), 0) AS total_unidades
                FROM saTraslado t
                LEFT JOIN saTrasladoReng r ON t.tras_num = r.tras_num
                LEFT JOIN saAlmacen ao ON t.alm_orig = ao.co_alma
                LEFT JOIN saAlmacen atmp ON t.alm_tmp = atmp.co_alma
                LEFT JOIN saAlmacen ad ON t.alm_dest = ad.co_alma
                WHERE ${baseWhere}
                GROUP BY
                    t.tras_num, t.motivo_glo, t.fecha, t.tasa, t.co_mone,
                    t.alm_orig, ao.des_alma, t.alm_tmp, atmp.des_alma, t.alm_dest, ad.des_alma,
                    t.confirma, t.fec_sal, t.fec_conf, t.anulado,
                    t.co_us_in, t.co_sucu_in, t.fe_us_in, t.co_us_mo, t.fe_us_mo
            )
        `;

        const [resList, resMetrics] = await Promise.all([
            reqData.query(`
                ${ctePrefix(baseWhereData)}
                SELECT *, COUNT(*) OVER() AS total_filtered
                FROM TrasSummary
                WHERE ${listWhere}
                ORDER BY fe_us_in DESC, tras_num DESC
                OFFSET ${offset} ROWS FETCH NEXT ${limit} ROWS ONLY
            `),
            reqMetrics.query(`
                ${ctePrefix(baseWhereMetrics)}
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN anulado = 0 AND confirma = 0 THEN 1 ELSE 0 END) AS pendientes,
                    SUM(CASE WHEN anulado = 0 AND confirma = 1 THEN 1 ELSE 0 END) AS confirmados,
                    SUM(CASE WHEN anulado = 1 THEN 1 ELSE 0 END) AS anulados
                FROM TrasSummary
            `)
        ]);

        const rows = resList.recordset || [];
        const totalFiltered = rows.length > 0 ? Number(rows[0].total_filtered || 0) : 0;
        const mRow = resMetrics.recordset?.[0] || {};

        return res.status(200).json({
            success: true,
            page,
            limit,
            total_items: totalFiltered,
            total_pages: Math.ceil(totalFiltered / limit),
            count: rows.length,
            data: rows.map(({ total_filtered, ...rest }) => rest),
            metrics: {
                total: Number(mRow.total || 0),
                pendientes: Number(mRow.pendientes || 0),
                confirmados: Number(mRow.confirmados || 0),
                anulados: Number(mRow.anulados || 0)
            }
        });
    } catch (error) {
        console.error('[TRASLADOS ALMACEN GET / ERROR]:', error.message);
        return res.status(500).json({ success: false, message: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// GET /api/v1/traslados-almacen/:tras_num
// ────────────────────────────────────────────────────────────────────────────
router.get('/:tras_num', async (req, res) => {
    const { tras_num } = req.params;
    try {
        const pool = await resolvePool(req);
        const [hdrRes, rengRes] = await Promise.all([
            pool.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .query(`
                    SELECT TOP 1
                        RTRIM(t.tras_num) AS tras_num,
                        RTRIM(ISNULL(t.motivo_glo, '')) AS motivo_glo,
                        t.fecha,
                        t.tasa,
                        RTRIM(t.co_mone) AS co_mone,
                        RTRIM(t.alm_orig) AS alm_orig,
                        RTRIM(ISNULL(ao.des_alma, t.alm_orig)) AS des_orig,
                        RTRIM(t.alm_tmp) AS alm_tmp,
                        RTRIM(ISNULL(atmp.des_alma, t.alm_tmp)) AS des_tmp,
                        RTRIM(ISNULL(t.alm_dest, '')) AS alm_dest,
                        RTRIM(ISNULL(ad.des_alma, ISNULL(t.alm_dest, ''))) AS des_dest,
                        t.confirma,
                        t.fec_sal,
                        t.fec_conf,
                        t.anulado,
                        RTRIM(t.co_us_in) AS co_us_in,
                        RTRIM(ISNULL(t.co_sucu_in, '')) AS co_sucu_in,
                        t.fe_us_in,
                        RTRIM(ISNULL(t.co_us_mo, '')) AS co_us_mo,
                        RTRIM(ISNULL(t.co_sucu_mo, '')) AS co_sucu_mo,
                        t.fe_us_mo
                    FROM saTraslado t
                    LEFT JOIN saAlmacen ao ON t.alm_orig = ao.co_alma
                    LEFT JOIN saAlmacen atmp ON t.alm_tmp = atmp.co_alma
                    LEFT JOIN saAlmacen ad ON t.alm_dest = ad.co_alma
                    WHERE LTRIM(RTRIM(t.tras_num)) = LTRIM(RTRIM(@tras_num))
                `),
            pool.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .query(`
                    SELECT
                        r.reng_num,
                        RTRIM(r.co_art) AS co_art,
                        RTRIM(ISNULL(a.art_des, r.co_art)) AS art_des,
                        RTRIM(ISNULL(a.tipo, 'V')) AS tipo_art,
                        RTRIM(r.co_uni) AS co_uni,
                        RTRIM(ISNULL(u.des_uni, r.co_uni)) AS des_uni,
                        r.total_art,
                        r.cost_unit
                    FROM saTrasladoReng r
                    LEFT JOIN saArticulo a ON r.co_art = a.co_art
                    LEFT JOIN saUnidad u ON r.co_uni = u.co_uni
                    WHERE LTRIM(RTRIM(r.tras_num)) = LTRIM(RTRIM(@tras_num))
                    ORDER BY r.reng_num ASC
                `)
        ]);

        if (!hdrRes.recordset || hdrRes.recordset.length === 0) {
            return res.status(404).json({ success: false, message: `Traslado ${tras_num} no encontrado.` });
        }

        const header = hdrRes.recordset[0];
        header.renglones = rengRes.recordset || [];
        return res.status(200).json({ success: true, data: header });
    } catch (error) {
        console.error('[TRASLADOS ALMACEN GET /:tras_num ERROR]:', error.message);
        return res.status(500).json({ success: false, message: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// POST /api/v1/traslados-almacen — Crea traslado en tránsito (alm_orig -> alm_tmp)
// ────────────────────────────────────────────────────────────────────────────
router.post('/', async (req, res) => {
    const data = req.body || {};

    if (!Array.isArray(data.renglones) || data.renglones.length === 0) {
        return res.status(400).json({ success: false, message: 'El traslado debe contener al menos un artículo.' });
    }

    const almOrig = String(data.alm_orig || '').trim();
    const almDest = String(data.alm_dest || '').trim();

    if (!almOrig) {
        return res.status(400).json({ success: false, message: 'Debe seleccionar el almacén de origen.' });
    }
    if (almDest && almOrig.toUpperCase() === almDest.toUpperCase()) {
        return res.status(400).json({ success: false, message: 'El almacén de origen y destino no pueden ser iguales.' });
    }

    try {
        const pool = await resolvePool(req);
        const [{ normal, temporal, all }, auditInfo, { coMone, tasaDia }] = await Promise.all([
            resolveAlmacenesInfo(pool),
            resolveAuditBranchAndUser(pool, data, req, false),
            resolveCurrencyAndRate(pool, data)
        ]);
        const { sucuCode, auditUser } = auditInfo;

        const origInfo = all.find(a => a.co_alma.toUpperCase() === almOrig.toUpperCase());
        const destInfo = almDest ? all.find(a => a.co_alma.toUpperCase() === almDest.toUpperCase()) : null;
        if (!origInfo || origInfo.alm_temp) {
            return res.status(400).json({ success: false, message: `El almacén origen "${almOrig}" no es válido.` });
        }
        if (almDest && (!destInfo || destInfo.alm_temp)) {
            return res.status(400).json({ success: false, message: `El almacén destino "${almDest}" no es válido.` });
        }

        const almTmp = String(temporal?.co_alma || '999').trim();

        const artCodes = [...new Set(data.renglones.map(r => String(r.co_art || '').trim()).filter(Boolean))];
        const artInfoMap = await resolveDefaultArticleCosts(pool, artCodes, coMone, tasaDia);

        const preparedLines = [];
        for (const reng of data.renglones) {
            const qty = Math.abs(Number(reng.total_art || 0));
            if (qty <= 0) continue;
            const coArtClean = String(reng.co_art || '').trim();
            if (!coArtClean) continue;
            const artMeta = artInfoMap.get(coArtClean.toUpperCase());
            const resolvedUni = await resolveUnidadArticulo(pool, coArtClean, reng.co_uni, auditUser, sucuCode);
            const rawCost = Number(reng.cost_unit || 0);
            const costUnit = rawCost > 0 ? rawCost : (artMeta?.defaultCost || 0);

            preparedLines.push({
                coArtClean,
                artDes: reng.art_des || artMeta?.art_des || coArtClean,
                coUni: resolvedUni || '01',
                qty,
                costUnit
            });
        }

        if (preparedLines.length === 0) {
            return res.status(400).json({ success: false, message: 'No hay renglones válidos con cantidad mayor a cero.' });
        }

        const defaultMotivo = destInfo
            ? `TRASLADO ${origInfo.des_alma} A ${destInfo.des_alma}`
            : `TRASLADO DESDE ${origInfo.des_alma}`;
        const motivoGlo = String(data.motivo_glo || data.motivo || defaultMotivo).trim().substring(0, 80);
        const today = new Date();

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            const serviceArts = await validateOriginStockInTransaction(transaction, origInfo.co_alma, preparedLines);

            const corrRes = await getProximoConsecutivo({
                runner: transaction,
                co_tipo_serie: 'TRASLADO',
                co_sucur: sucuCode || '01'
            });
            const trasNum = corrRes?.docNum;
            if (!trasNum) {
                throw new Error('No se pudo generar el correlativo de traslado (TRAS_NUM) en Profit Plus.');
            }

            const hdrGuidRes = await transaction.request().query('SELECT NEWID() AS guid');
            const hdrRowguid = hdrGuidRes.recordset[0].guid;

            await transaction.request()
                .input('tras_num', sql.Char(20), padProfit(trasNum, 20))
                .input('motivo_glo', sql.VarChar(80), motivoGlo)
                .input('fecha', sql.SmallDateTime, today)
                .input('tasa', sql.Decimal(21, 8), tasaDia)
                .input('co_mone', sql.Char(6), padProfit(coMone, 6))
                .input('alm_orig', sql.Char(6), padProfit(origInfo.co_alma, 6))
                .input('alm_tmp', sql.Char(6), padProfit(almTmp, 6))
                .input('alm_dest', sql.Char(6), destInfo ? padProfit(destInfo.co_alma, 6) : null)
                .input('monto_dist', sql.Decimal(18, 2), 0)
                .input('confirma', sql.Bit, 0)
                .input('fec_sal', sql.SmallDateTime, today)
                .input('fec_conf', sql.SmallDateTime, today)
                .input('anulado', sql.Bit, 0)
                .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                .input('rowguid', sql.UniqueIdentifier, hdrRowguid)
                .query(`
                    INSERT INTO saTraslado (
                        tras_num, motivo_glo, fecha, tasa, co_mone,
                        alm_orig, alm_tmp, alm_dest, monto_dist,
                        confirma, fec_sal, fec_conf, anulado,
                        seriales_s, seriales_e, numcom, feccom, dis_cen,
                        campo1, campo2, campo3, campo4, campo5, campo6, campo7, campo8,
                        co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                    ) VALUES (
                        @tras_num, @motivo_glo, @fecha, @tasa, @co_mone,
                        @alm_orig, @alm_tmp, @alm_dest, @monto_dist,
                        @confirma, @fec_sal, @fec_conf, @anulado,
                        NULL, NULL, NULL, NULL, NULL,
                        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                        @co_us_in, @co_sucu_in, GETDATE(), @co_us_mo, @co_sucu_mo, GETDATE(), @rowguid
                    )
                `);

            let rengNum = 1;
            for (const line of preparedLines) {
                const rengGuidRes = await transaction.request().query('SELECT NEWID() AS guid');
                const rengRowguid = rengGuidRes.recordset[0].guid;

                await transaction.request()
                    .input('tras_num', sql.Char(20), padProfit(trasNum, 20))
                    .input('reng_num', sql.Int, rengNum)
                    .input('co_art', sql.Char(30), padProfit(line.coArtClean, 30))
                    .input('total_art', sql.Decimal(18, 5), line.qty)
                    .input('stotal_art', sql.Decimal(18, 5), 0)
                    .input('co_uni', sql.Char(6), padProfit(line.coUni, 6))
                    .input('sco_uni', sql.Char(6), null)
                    .input('cost_unit', sql.Decimal(18, 5), line.costUnit)
                    .input('lote_asignado', sql.Bit, 0)
                    .input('costo_adi1', sql.Decimal(18, 5), 0)
                    .input('costo_adi2', sql.Decimal(18, 5), 0)
                    .input('costo_adi3', sql.Decimal(18, 5), 0)
                    .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                    .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                    .input('rowguid', sql.UniqueIdentifier, rengRowguid)
                    .query(`
                        INSERT INTO saTrasladoReng (
                            tras_num, reng_num, co_art, total_art, stotal_art, co_uni, sco_uni,
                            cost_unit, lote_asignado, costo_adi1, costo_adi2, costo_adi3,
                            co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                        ) VALUES (
                            @tras_num, @reng_num, @co_art, @total_art, @stotal_art, @co_uni, @sco_uni,
                            @cost_unit, @lote_asignado, @costo_adi1, @costo_adi2, @costo_adi3,
                            @co_us_in, @co_sucu_in, GETDATE(), @co_us_mo, @co_sucu_mo, GETDATE(), @rowguid
                        )
                    `);

                await adjustWarehouseStock(transaction, line.coArtClean, origInfo.co_alma, -line.qty, serviceArts);
                await adjustWarehouseStock(transaction, line.coArtClean, almTmp, line.qty, serviceArts);
                rengNum++;
            }

            await rebuildTrasladoCostosSafe(transaction, trasNum);

            await insertPistaSafe(transaction, {
                user: auditUser,
                sucu: sucuCode,
                tabla: 'saTraslado',
                rowguid: hdrRowguid,
                tipoOp: 'I',
                campos: trasNum
            });

            await transaction.commit();
            const destLabel = destInfo ? destInfo.des_alma : (temporal?.des_alma || 'TEMPORAL');
            console.log(`✅ [TRASLADOS ALMACEN CREATE] ${trasNum}: ${origInfo.co_alma} -> ${almTmp}${destInfo ? ` -> ${destInfo.co_alma}` : ''} (${preparedLines.length} rengs).`);
            return res.status(201).json({
                success: true,
                message: `Traslado ${String(trasNum).trim()} creado en tránsito (${destLabel}).`,
                tras_num: String(trasNum).trim()
            });
        } catch (err) {
            console.error('❌ [TRASLADOS ALMACEN CREATE ERROR]:', err);
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }
    } catch (error) {
        return res.status(500).json({
            success: false,
            message: error.message || 'Error al registrar el traslado entre almacenes.'
        });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// PUT /api/v1/traslados-almacen/:tras_num — Edita traslado pendiente
// ────────────────────────────────────────────────────────────────────────────
router.put('/:tras_num', async (req, res) => {
    const { tras_num } = req.params;
    const data = req.body || {};

    if (!tras_num) {
        return res.status(400).json({ success: false, message: 'El número de traslado es requerido.' });
    }
    if (!Array.isArray(data.renglones) || data.renglones.length === 0) {
        return res.status(400).json({ success: false, message: 'El traslado debe contener al menos un artículo.' });
    }

    const almOrig = String(data.alm_orig || '').trim();
    const almDest = String(data.alm_dest || '').trim();
    if (!almOrig) {
        return res.status(400).json({ success: false, message: 'Debe seleccionar el almacén de origen.' });
    }
    if (almDest && almOrig.toUpperCase() === almDest.toUpperCase()) {
        return res.status(400).json({ success: false, message: 'El almacén de origen y destino no pueden ser iguales.' });
    }

    try {
        const pool = await resolvePool(req);

        const existingRes = await pool.request()
            .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
            .query(`
                SELECT TOP 1 RTRIM(tras_num) AS tras_num, motivo_glo, co_mone,
                       RTRIM(alm_orig) AS alm_orig, RTRIM(alm_tmp) AS alm_tmp, RTRIM(alm_dest) AS alm_dest,
                       confirma, anulado, rowguid, RTRIM(ISNULL(co_sucu_in, '01')) AS co_sucu_in
                FROM saTraslado
                WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))
            `);

        if (!existingRes.recordset || existingRes.recordset.length === 0) {
            return res.status(404).json({ success: false, message: `Traslado ${tras_num} no encontrado.` });
        }

        const existingHeader = existingRes.recordset[0];
        if (existingHeader.anulado) {
            return res.status(400).json({ success: false, message: `El traslado ${tras_num} está anulado y no puede editarse.` });
        }
        if (existingHeader.confirma) {
            return res.status(400).json({ success: false, message: `El traslado ${tras_num} ya fue autorizado/confirmado y no puede editarse.` });
        }

        const oldRengRes = await pool.request()
            .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
            .query(`
                SELECT r.co_art, r.total_art, RTRIM(ISNULL(a.tipo, 'V')) AS tipo_art
                FROM saTrasladoReng r
                LEFT JOIN saArticulo a ON r.co_art = a.co_art
                WHERE LTRIM(RTRIM(r.tras_num)) = LTRIM(RTRIM(@tras_num))
            `);
        const oldLines = oldRengRes.recordset || [];

        const [{ all, temporal }, auditInfo, { coMone, tasaDia }] = await Promise.all([
            resolveAlmacenesInfo(pool),
            resolveAuditBranchAndUser(pool, data, req, true),
            resolveCurrencyAndRate(pool, data, existingHeader)
        ]);
        const { sucuCode, auditUser } = auditInfo;

        const origInfo = all.find(a => a.co_alma.toUpperCase() === almOrig.toUpperCase());
        const destInfo = almDest ? all.find(a => a.co_alma.toUpperCase() === almDest.toUpperCase()) : null;
        if (!origInfo || origInfo.alm_temp) {
            return res.status(400).json({ success: false, message: `El almacén origen "${almOrig}" no es válido.` });
        }
        if (almDest && (!destInfo || destInfo.alm_temp)) {
            return res.status(400).json({ success: false, message: `El almacén destino "${almDest}" no es válido.` });
        }

        const almTmp = String(existingHeader.alm_tmp || temporal?.co_alma || '999').trim();

        const artCodes = [...new Set(data.renglones.map(r => String(r.co_art || '').trim()).filter(Boolean))];
        const artInfoMap = await resolveDefaultArticleCosts(pool, artCodes, coMone, tasaDia);

        const preparedLines = [];
        for (const reng of data.renglones) {
            const qty = Math.abs(Number(reng.total_art || 0));
            if (qty <= 0) continue;
            const coArtClean = String(reng.co_art || '').trim();
            if (!coArtClean) continue;
            const artMeta = artInfoMap.get(coArtClean.toUpperCase());
            const resolvedUni = await resolveUnidadArticulo(pool, coArtClean, reng.co_uni, auditUser, sucuCode);
            const rawCost = Number(reng.cost_unit || 0);
            const costUnit = rawCost > 0 ? rawCost : (artMeta?.defaultCost || 0);

            preparedLines.push({
                coArtClean,
                artDes: reng.art_des || artMeta?.art_des || coArtClean,
                coUni: resolvedUni || '01',
                qty,
                costUnit
            });
        }

        if (preparedLines.length === 0) {
            return res.status(400).json({ success: false, message: 'No hay renglones válidos con cantidad mayor a cero.' });
        }

        const motivoGlo = String(data.motivo_glo || data.motivo || existingHeader.motivo_glo || 'Traslado entre Almacenes').trim().substring(0, 80);

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            // 1. Revertir stock en tránsito del documento anterior
            for (const old of oldLines) {
                if (String(old.tipo_art || '').trim().toUpperCase() === 'S') continue;
                const oldQty = Math.abs(Number(old.total_art || 0));
                if (oldQty <= 0) continue;
                await adjustWarehouseStock(transaction, old.co_art, existingHeader.alm_orig, oldQty);
                await adjustWarehouseStock(transaction, old.co_art, existingHeader.alm_tmp, -oldQty);
            }

            // 2. Validar stock disponible en el origen seleccionado
            const serviceArts = await validateOriginStockInTransaction(transaction, origInfo.co_alma, preparedLines);

            // 3. Reemplazar renglones y actualizar cabecera
            await transaction.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .query('DELETE FROM saTrasladoReng WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))');

            let rengNum = 1;
            for (const line of preparedLines) {
                const rengGuidRes = await transaction.request().query('SELECT NEWID() AS guid');
                const rengRowguid = rengGuidRes.recordset[0].guid;

                await transaction.request()
                    .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                    .input('reng_num', sql.Int, rengNum)
                    .input('co_art', sql.Char(30), padProfit(line.coArtClean, 30))
                    .input('total_art', sql.Decimal(18, 5), line.qty)
                    .input('stotal_art', sql.Decimal(18, 5), 0)
                    .input('co_uni', sql.Char(6), padProfit(line.coUni, 6))
                    .input('sco_uni', sql.Char(6), null)
                    .input('cost_unit', sql.Decimal(18, 5), line.costUnit)
                    .input('lote_asignado', sql.Bit, 0)
                    .input('costo_adi1', sql.Decimal(18, 5), 0)
                    .input('costo_adi2', sql.Decimal(18, 5), 0)
                    .input('costo_adi3', sql.Decimal(18, 5), 0)
                    .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                    .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                    .input('rowguid', sql.UniqueIdentifier, rengRowguid)
                    .query(`
                        INSERT INTO saTrasladoReng (
                            tras_num, reng_num, co_art, total_art, stotal_art, co_uni, sco_uni,
                            cost_unit, lote_asignado, costo_adi1, costo_adi2, costo_adi3,
                            co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                        ) VALUES (
                            @tras_num, @reng_num, @co_art, @total_art, @stotal_art, @co_uni, @sco_uni,
                            @cost_unit, @lote_asignado, @costo_adi1, @costo_adi2, @costo_adi3,
                            @co_us_in, @co_sucu_in, GETDATE(), @co_us_mo, @co_sucu_mo, GETDATE(), @rowguid
                        )
                    `);

                await adjustWarehouseStock(transaction, line.coArtClean, origInfo.co_alma, -line.qty, serviceArts);
                await adjustWarehouseStock(transaction, line.coArtClean, almTmp, line.qty, serviceArts);
                rengNum++;
            }

            await transaction.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .input('motivo_glo', sql.VarChar(80), motivoGlo)
                .input('co_mone', sql.Char(6), padProfit(coMone, 6))
                .input('tasa', sql.Decimal(21, 8), tasaDia)
                .input('alm_orig', sql.Char(6), padProfit(origInfo.co_alma, 6))
                .input('alm_tmp', sql.Char(6), padProfit(almTmp, 6))
                .input('alm_dest', sql.Char(6), destInfo ? padProfit(destInfo.co_alma, 6) : null)
                .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                .query(`
                    UPDATE saTraslado
                    SET motivo_glo = @motivo_glo,
                        co_mone = @co_mone,
                        tasa = @tasa,
                        alm_orig = @alm_orig,
                        alm_tmp = @alm_tmp,
                        alm_dest = @alm_dest,
                        co_us_mo = @co_us_mo,
                        co_sucu_mo = @co_sucu_mo,
                        fe_us_mo = GETDATE()
                    WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))
                `);

            await rebuildTrasladoCostosSafe(transaction, tras_num);

            await insertPistaSafe(transaction, {
                user: auditUser,
                sucu: sucuCode,
                tabla: 'saTraslado',
                rowguid: existingHeader.rowguid,
                tipoOp: 'M',
                campos: tras_num
            });

            await transaction.commit();
            return res.status(200).json({
                success: true,
                message: `Traslado ${String(tras_num).trim()} modificado exitosamente.`,
                tras_num: String(tras_num).trim()
            });
        } catch (err) {
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }
    } catch (error) {
        console.error('❌ [TRASLADOS ALMACEN EDIT ERROR]:', error.message);
        return res.status(500).json({
            success: false,
            message: error.message || `Error al modificar traslado ${tras_num}.`
        });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// POST /api/v1/traslados-almacen/:tras_num/confirmar — Autoriza/Confirma traslado (total o selectivo)
// ────────────────────────────────────────────────────────────────────────────
router.post('/:tras_num/confirmar', async (req, res) => {
    const { tras_num } = req.params;
    const data = req.body || {};

    try {
        const pool = await resolvePool(req);

        const hdrRes = await pool.request()
            .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
            .query(`
                SELECT TOP 1 RTRIM(t.tras_num) AS tras_num,
                       RTRIM(ISNULL(t.motivo_glo, '')) AS motivo_glo,
                       RTRIM(t.alm_orig) AS alm_orig,
                       RTRIM(ISNULL(ao.des_alma, t.alm_orig)) AS des_orig,
                       RTRIM(t.alm_tmp) AS alm_tmp,
                       RTRIM(ISNULL(t.alm_dest, '')) AS alm_dest,
                       t.confirma, t.anulado, t.rowguid,
                       RTRIM(ISNULL(t.co_us_in, '')) AS co_us_in,
                       RTRIM(ISNULL(t.co_sucu_in, '01')) AS co_sucu_in
                FROM saTraslado t
                LEFT JOIN saAlmacen ao ON t.alm_orig = ao.co_alma
                WHERE LTRIM(RTRIM(t.tras_num)) = LTRIM(RTRIM(@tras_num))
            `);

        if (!hdrRes.recordset || hdrRes.recordset.length === 0) {
            return res.status(404).json({ success: false, message: `Traslado ${tras_num} no encontrado.` });
        }

        const hdr = hdrRes.recordset[0];
        if (hdr.anulado) {
            return res.status(400).json({ success: false, message: `El traslado ${tras_num} está anulado y no puede autorizarse.` });
        }
        if (hdr.confirma) {
            return res.status(200).json({ success: true, already_confirmed: true, message: `El traslado ${tras_num} ya fue autorizado anteriormente.` });
        }

        const targetDest = String(data.alm_dest || hdr.alm_dest || '').trim();
        if (!targetDest) {
            return res.status(400).json({ success: false, message: 'Debe seleccionar el almacén de destino para confirmar el traslado.' });
        }
        if (targetDest.toUpperCase() === hdr.alm_orig.toUpperCase()) {
            return res.status(400).json({ success: false, message: 'El almacén de destino no puede ser igual al almacén de origen.' });
        }

        const unselectedAction = String(data.unselected_action || 'keep_pending').trim().toLowerCase() === 'return_origin'
            ? 'return_origin'
            : 'keep_pending';

        const [{ all }, rengRes, auditInfo] = await Promise.all([
            resolveAlmacenesInfo(pool),
            pool.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .query(`
                    SELECT r.reng_num,
                           RTRIM(r.co_art) AS co_art,
                           r.total_art,
                           ISNULL(r.stotal_art, 0) AS stotal_art,
                           RTRIM(r.co_uni) AS co_uni,
                           RTRIM(ISNULL(r.sco_uni, '')) AS sco_uni,
                           ISNULL(r.cost_unit, 0) AS cost_unit,
                           ISNULL(r.lote_asignado, 0) AS lote_asignado,
                           ISNULL(r.costo_adi1, 0) AS costo_adi1,
                           ISNULL(r.costo_adi2, 0) AS costo_adi2,
                           ISNULL(r.costo_adi3, 0) AS costo_adi3,
                           RTRIM(ISNULL(r.co_us_in, '')) AS co_us_in,
                           RTRIM(ISNULL(r.co_sucu_in, '')) AS co_sucu_in,
                           r.fe_us_in,
                           RTRIM(ISNULL(a.tipo, 'V')) AS tipo_art,
                           RTRIM(ISNULL(a.art_des, r.co_art)) AS art_des
                    FROM saTrasladoReng r
                    LEFT JOIN saArticulo a ON r.co_art = a.co_art
                    WHERE LTRIM(RTRIM(r.tras_num)) = LTRIM(RTRIM(@tras_num))
                    ORDER BY r.reng_num ASC
                `),
            resolveAuditBranchAndUser(pool, data, req, true)
        ]);

        const destInfo = all.find(a => a.co_alma.toUpperCase() === targetDest.toUpperCase());
        if (!destInfo || destInfo.alm_temp) {
            return res.status(400).json({ success: false, message: `El almacén destino "${targetDest}" no es válido.` });
        }

        const lines = rengRes.recordset || [];
        if (lines.length === 0) {
            return res.status(400).json({ success: false, message: `El traslado ${tras_num} no tiene artículos registrados.` });
        }

        const lineByReng = new Map();
        for (const l of lines) {
            lineByReng.set(Number(l.reng_num), l);
        }

        let confirmedLines = [];
        let remainderLines = [];

        if (data.items === undefined || data.items === null) {
            confirmedLines = lines.map(l => ({
                ...l,
                confirmQty: Math.abs(Number(l.total_art || 0))
            })).filter(l => l.confirmQty > 0.00001);
        } else {
            if (!Array.isArray(data.items) || data.items.length === 0) {
                return res.status(400).json({ success: false, message: 'Debe seleccionar al menos un artículo para confirmar.' });
            }

            const selectedMap = new Map();
            for (const reqItem of data.items) {
                const rengNum = parseInt(reqItem?.reng_num, 10);
                if (!Number.isInteger(rengNum) || !lineByReng.has(rengNum)) {
                    return res.status(400).json({ success: false, message: `Renglón inválido en la selección (${reqItem?.reng_num}).` });
                }
                if (selectedMap.has(rengNum)) {
                    return res.status(400).json({ success: false, message: `El renglón ${rengNum} está duplicado en la selección.` });
                }
                const origLine = lineByReng.get(rengNum);
                const origQty = Math.abs(Number(origLine.total_art || 0));
                const rawQty = reqItem?.confirm_qty !== undefined && reqItem?.confirm_qty !== null
                    ? Number(reqItem.confirm_qty)
                    : origQty;
                if (!Number.isFinite(rawQty) || rawQty < 0) {
                    return res.status(400).json({ success: false, message: `Cantidad inválida para el artículo ${origLine.co_art}.` });
                }
                if (rawQty > origQty + 0.00001) {
                    return res.status(400).json({
                        success: false,
                        message: `La cantidad a confirmar de "${origLine.art_des}" (${rawQty}) supera lo trasladado (${origQty}).`
                    });
                }
                selectedMap.set(rengNum, Math.min(rawQty, origQty));
            }

            for (const l of lines) {
                const origQty = Math.abs(Number(l.total_art || 0));
                const confirmQty = selectedMap.has(Number(l.reng_num))
                    ? Number(selectedMap.get(Number(l.reng_num)))
                    : 0;
                const remQty = Number((origQty - confirmQty).toFixed(5));

                if (confirmQty > 0.00001) {
                    confirmedLines.push({ ...l, confirmQty });
                }
                if (remQty > 0.00001) {
                    remainderLines.push({ ...l, remainderQty: remQty });
                }
            }
        }

        if (confirmedLines.length === 0) {
            return res.status(400).json({
                success: false,
                message: 'Debe seleccionar al menos un artículo con cantidad mayor a cero para confirmar.'
            });
        }

        const { sucuCode, auditUser } = auditInfo;

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            // 1. Ingresar al almacén destino los artículos seleccionados (alm_tmp -> destInfo)
            for (const line of confirmedLines) {
                if (String(line.tipo_art || '').trim().toUpperCase() === 'S') continue;
                const qty = Math.abs(Number(line.confirmQty || 0));
                if (qty <= 0) continue;
                await adjustWarehouseStock(transaction, line.co_art, hdr.alm_tmp, -qty);
                await adjustWarehouseStock(transaction, line.co_art, destInfo.co_alma, qty);
            }

            let remainderTrasNum = null;

            if (remainderLines.length > 0) {
                // Confirmación parcial: reescribir saTrasladoReng de este traslado solo con lo confirmado
                await transaction.request()
                    .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                    .query('DELETE FROM saTrasladoReng WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))');

                let confRengNum = 1;
                for (const line of confirmedLines) {
                    const rengGuidRes = await transaction.request().query('SELECT NEWID() AS guid');
                    const rengRowguid = rengGuidRes.recordset[0].guid;

                    await transaction.request()
                        .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                        .input('reng_num', sql.Int, confRengNum)
                        .input('co_art', sql.Char(30), padProfit(line.co_art, 30))
                        .input('total_art', sql.Decimal(18, 5), line.confirmQty)
                        .input('stotal_art', sql.Decimal(18, 5), Number(line.stotal_art || 0))
                        .input('co_uni', sql.Char(6), padProfit(line.co_uni || '01', 6))
                        .input('sco_uni', sql.Char(6), line.sco_uni ? padProfit(line.sco_uni, 6) : null)
                        .input('cost_unit', sql.Decimal(18, 5), Number(line.cost_unit || 0))
                        .input('lote_asignado', sql.Bit, line.lote_asignado ? 1 : 0)
                        .input('costo_adi1', sql.Decimal(18, 5), Number(line.costo_adi1 || 0))
                        .input('costo_adi2', sql.Decimal(18, 5), Number(line.costo_adi2 || 0))
                        .input('costo_adi3', sql.Decimal(18, 5), Number(line.costo_adi3 || 0))
                        .input('co_us_in', sql.Char(6), padProfit(line.co_us_in || hdr.co_us_in || auditUser, 6))
                        .input('co_sucu_in', sql.Char(6), padProfit(line.co_sucu_in || hdr.co_sucu_in || sucuCode, 6))
                        .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                        .input('rowguid', sql.UniqueIdentifier, rengRowguid)
                        .query(`
                            INSERT INTO saTrasladoReng (
                                tras_num, reng_num, co_art, total_art, stotal_art, co_uni, sco_uni,
                                cost_unit, lote_asignado, costo_adi1, costo_adi2, costo_adi3,
                                co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                            ) VALUES (
                                @tras_num, @reng_num, @co_art, @total_art, @stotal_art, @co_uni, @sco_uni,
                                @cost_unit, @lote_asignado, @costo_adi1, @costo_adi2, @costo_adi3,
                                @co_us_in, @co_sucu_in, GETDATE(), @co_us_mo, @co_sucu_mo, GETDATE(), @rowguid
                            )
                        `);
                    confRengNum++;
                }

                await transaction.request()
                    .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                    .input('alm_dest', sql.Char(6), padProfit(destInfo.co_alma, 6))
                    .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                    .query(`
                        UPDATE saTraslado
                        SET alm_dest = @alm_dest,
                            confirma = 1,
                            fec_conf = GETDATE(),
                            co_us_mo = @co_us_mo,
                            co_sucu_mo = @co_sucu_mo,
                            fe_us_mo = GETDATE()
                        WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))
                    `);

                await rebuildTrasladoCostosSafe(transaction, tras_num);

                if (unselectedAction === 'return_origin') {
                    // Devolver los artículos/cantidades no confirmados desde temporal al almacén origen
                    for (const rem of remainderLines) {
                        if (String(rem.tipo_art || '').trim().toUpperCase() === 'S') continue;
                        const qty = Math.abs(Number(rem.remainderQty || 0));
                        if (qty <= 0) continue;
                        await adjustWarehouseStock(transaction, rem.co_art, hdr.alm_tmp, -qty);
                        await adjustWarehouseStock(transaction, rem.co_art, hdr.alm_orig, qty);
                    }
                } else {
                    // Dejar remanente en tránsito generando un nuevo traslado pendiente (conserva stock en alm_tmp)
                    const corrRes = await getProximoConsecutivo({
                        runner: transaction,
                        co_tipo_serie: 'TRASLADO',
                        co_sucur: hdr.co_sucu_in || sucuCode || '01'
                    });
                    const rawRemNum = corrRes?.docNum;
                    if (!rawRemNum) {
                        throw new Error('No se pudo generar el correlativo de traslado para el remanente pendiente.');
                    }
                    remainderTrasNum = String(rawRemNum).trim();

                    const remHdrGuidRes = await transaction.request().query('SELECT NEWID() AS guid');
                    const remRowguid = remHdrGuidRes.recordset[0].guid;
                    const remMotivo = (`REMANENTE ${String(tras_num).trim()}${hdr.motivo_glo ? ' - ' + hdr.motivo_glo : ''}`)
                        .trim()
                        .substring(0, 80);

                    await transaction.request()
                        .input('rem_tras_num', sql.Char(20), padProfit(remainderTrasNum, 20))
                        .input('orig_tras_num', sql.Char(20), padProfit(tras_num, 20))
                        .input('rem_motivo', sql.VarChar(80), remMotivo)
                        .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                        .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                        .input('rem_rowguid', sql.UniqueIdentifier, remRowguid)
                        .query(`
                            INSERT INTO saTraslado (
                                tras_num, motivo_glo, fecha, tasa, co_mone,
                                alm_orig, alm_tmp, alm_dest, monto_dist,
                                confirma, fec_sal, fec_conf, anulado,
                                seriales_s, seriales_e, numcom, feccom, dis_cen,
                                campo1, campo2, campo3, campo4, campo5, campo6, campo7, campo8,
                                co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                            )
                            SELECT
                                @rem_tras_num, @rem_motivo, fecha, tasa, co_mone,
                                alm_orig, alm_tmp, NULL, 0,
                                0, fec_sal, fecha, 0,
                                NULL, NULL, NULL, NULL, NULL,
                                NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                                co_us_in, co_sucu_in, GETDATE(), @co_us_mo, @co_sucu_mo, GETDATE(), @rem_rowguid
                            FROM saTraslado
                            WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@orig_tras_num))
                        `);

                    let remRengNum = 1;
                    for (const rem of remainderLines) {
                        const rengGuidRes = await transaction.request().query('SELECT NEWID() AS guid');
                        const rengRowguid = rengGuidRes.recordset[0].guid;

                        await transaction.request()
                            .input('tras_num', sql.Char(20), padProfit(remainderTrasNum, 20))
                            .input('reng_num', sql.Int, remRengNum)
                            .input('co_art', sql.Char(30), padProfit(rem.co_art, 30))
                            .input('total_art', sql.Decimal(18, 5), rem.remainderQty)
                            .input('stotal_art', sql.Decimal(18, 5), Number(rem.stotal_art || 0))
                            .input('co_uni', sql.Char(6), padProfit(rem.co_uni || '01', 6))
                            .input('sco_uni', sql.Char(6), rem.sco_uni ? padProfit(rem.sco_uni, 6) : null)
                            .input('cost_unit', sql.Decimal(18, 5), Number(rem.cost_unit || 0))
                            .input('lote_asignado', sql.Bit, rem.lote_asignado ? 1 : 0)
                            .input('costo_adi1', sql.Decimal(18, 5), Number(rem.costo_adi1 || 0))
                            .input('costo_adi2', sql.Decimal(18, 5), Number(rem.costo_adi2 || 0))
                            .input('costo_adi3', sql.Decimal(18, 5), Number(rem.costo_adi3 || 0))
                            .input('co_us_in', sql.Char(6), padProfit(rem.co_us_in || hdr.co_us_in || auditUser, 6))
                            .input('co_sucu_in', sql.Char(6), padProfit(rem.co_sucu_in || hdr.co_sucu_in || sucuCode, 6))
                            .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                            .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                            .input('rowguid', sql.UniqueIdentifier, rengRowguid)
                            .query(`
                                INSERT INTO saTrasladoReng (
                                    tras_num, reng_num, co_art, total_art, stotal_art, co_uni, sco_uni,
                                    cost_unit, lote_asignado, costo_adi1, costo_adi2, costo_adi3,
                                    co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                                ) VALUES (
                                    @tras_num, @reng_num, @co_art, @total_art, @stotal_art, @co_uni, @sco_uni,
                                    @cost_unit, @lote_asignado, @costo_adi1, @costo_adi2, @costo_adi3,
                                    @co_us_in, @co_sucu_in, GETDATE(), @co_us_mo, @co_sucu_mo, GETDATE(), @rowguid
                                )
                            `);
                        remRengNum++;
                    }

                    await rebuildTrasladoCostosSafe(transaction, remainderTrasNum);

                    await insertPistaSafe(transaction, {
                        user: auditUser,
                        sucu: sucuCode,
                        tabla: 'saTraslado',
                        rowguid: remRowguid,
                        tipoOp: 'I',
                        campos: remainderTrasNum
                    });
                }
            } else {
                await transaction.request()
                    .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                    .input('alm_dest', sql.Char(6), padProfit(destInfo.co_alma, 6))
                    .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                    .query(`
                        UPDATE saTraslado
                        SET alm_dest = @alm_dest,
                            confirma = 1,
                            fec_conf = GETDATE(),
                            co_us_mo = @co_us_mo,
                            co_sucu_mo = @co_sucu_mo,
                            fe_us_mo = GETDATE()
                        WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))
                    `);

                await rebuildTrasladoCostosSafe(transaction, tras_num);
            }

            await insertPistaSafe(transaction, {
                user: auditUser,
                sucu: sucuCode,
                tabla: 'saTraslado',
                rowguid: hdr.rowguid,
                tipoOp: 'M',
                campos: tras_num
            });

            await transaction.commit();

            const trimmedTras = String(tras_num).trim();
            let message = `Traslado ${trimmedTras} autorizado y recibido en almacén destino.`;
            if (remainderLines.length > 0) {
                message = remainderTrasNum
                    ? `Traslado ${trimmedTras} confirmado parcialmente (${confirmedLines.length} renglones). Remanente generado en tránsito: ${remainderTrasNum}.`
                    : `Traslado ${trimmedTras} confirmado parcialmente (${confirmedLines.length} renglones). El remanente fue devuelto al almacén origen (${hdr.alm_orig}).`;
            }

            console.log(`✅ [TRASLADOS ALMACEN CONFIRMAR] ${tras_num}: ${hdr.alm_tmp} -> ${destInfo.co_alma} (${confirmedLines.length} confirmados, ${remainderLines.length} remanentes) por ${auditUser}.`);
            return res.status(200).json({
                success: true,
                message,
                confirmed_count: confirmedLines.length,
                remaining_count: remainderLines.length,
                remainder_tras_num: remainderTrasNum,
                unselected_action: remainderLines.length > 0 ? unselectedAction : null
            });
        } catch (err) {
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }
    } catch (error) {
        console.error('❌ [TRASLADOS ALMACEN CONFIRMAR ERROR]:', error.message);
        return res.status(500).json({
            success: false,
            message: error.message || `Error al autorizar el traslado ${tras_num}.`
        });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// POST /api/v1/traslados-almacen/:tras_num/reversar — Reversa confirmación (alm_dest -> alm_tmp)
// ────────────────────────────────────────────────────────────────────────────
router.post('/:tras_num/reversar', async (req, res) => {
    const { tras_num } = req.params;
    const data = req.body || {};

    try {
        const pool = await resolvePool(req);

        const hdrRes = await pool.request()
            .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
            .query(`
                SELECT TOP 1 RTRIM(tras_num) AS tras_num,
                       fecha,
                       RTRIM(alm_orig) AS alm_orig,
                       RTRIM(alm_tmp) AS alm_tmp,
                       RTRIM(ISNULL(alm_dest, '')) AS alm_dest,
                       confirma, anulado, rowguid
                FROM saTraslado
                WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))
            `);

        if (!hdrRes.recordset || hdrRes.recordset.length === 0) {
            return res.status(404).json({ success: false, message: `Traslado ${tras_num} no encontrado.` });
        }

        const hdr = hdrRes.recordset[0];
        if (hdr.anulado) {
            return res.status(400).json({ success: false, message: `El traslado ${tras_num} está anulado y no puede reversarse.` });
        }
        if (!hdr.confirma) {
            return res.status(200).json({ success: true, already_pending: true, message: `El traslado ${tras_num} ya se encuentra en tránsito.` });
        }
        if (!hdr.alm_dest) {
            return res.status(400).json({ success: false, message: `El traslado ${tras_num} no tiene almacén destino para reversar.` });
        }

        const [rengRes, auditInfo] = await Promise.all([
            pool.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .query(`
                    SELECT r.co_art,
                           RTRIM(ISNULL(a.art_des, r.co_art)) AS art_des,
                           r.total_art,
                           RTRIM(ISNULL(a.tipo, 'V')) AS tipo_art
                    FROM saTrasladoReng r
                    LEFT JOIN saArticulo a ON r.co_art = a.co_art
                    WHERE LTRIM(RTRIM(r.tras_num)) = LTRIM(RTRIM(@tras_num))
                `),
            resolveAuditBranchAndUser(pool, data, req, true)
        ]);

        const lines = rengRes.recordset || [];
        const { sucuCode, auditUser } = auditInfo;

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            // Validar stock disponible en alm_dest antes de reversar hacia tránsito
            const totalsByArt = new Map();
            for (const line of lines) {
                if (String(line.tipo_art || '').trim().toUpperCase() === 'S') continue;
                const qty = Math.abs(Number(line.total_art || 0));
                if (qty <= 0) continue;
                const art = String(line.co_art || '').trim().toUpperCase();
                if (!totalsByArt.has(art)) {
                    totalsByArt.set(art, { co_art: art, art_des: line.art_des || art, qty: 0 });
                }
                totalsByArt.get(art).qty += qty;
            }

            const checks = Array.from(totalsByArt.values());
            if (checks.length > 0) {
                const stkReq = new sql.Request(transaction);
                stkReq.input('alm', sql.Char(6), padProfit(hdr.alm_dest, 6));
                const ph = checks.map((c, idx) => {
                    const p = `rev_art_${idx}`;
                    stkReq.input(p, sql.Char(30), padProfit(c.co_art, 30));
                    return `@${p}`;
                }).join(', ');
                const stkRes = await stkReq.query(`
                    SELECT LTRIM(RTRIM(co_art)) AS co_art,
                           ISNULL(SUM(stock), 0) AS stock_act
                    FROM saStockAlmacen
                    WHERE co_art IN (${ph})
                      AND LTRIM(RTRIM(co_alma)) = LTRIM(RTRIM(@alm))
                      AND LTRIM(RTRIM(tipo)) = 'ACT'
                    GROUP BY co_art
                `);
                const stockMap = new Map();
                for (const row of (stkRes.recordset || [])) {
                    stockMap.set(String(row.co_art || '').trim().toUpperCase(), Number(row.stock_act || 0));
                }

                const shortages = [];
                for (const chk of checks) {
                    const avail = stockMap.get(chk.co_art) || 0;
                    if (avail + 0.0001 < chk.qty) {
                        shortages.push(`"${chk.art_des}" (${chk.co_art}): actual ${avail.toFixed(2)}, requerido ${chk.qty.toFixed(2)}`);
                    }
                }
                if (shortages.length > 0) {
                    await transaction.rollback();
                    return res.status(400).json({
                        success: false,
                        message: `Stock insuficiente en almacén destino "${hdr.alm_dest}" para reversar: ${shortages.join(' | ')}`
                    });
                }
            }

            for (const line of lines) {
                if (String(line.tipo_art || '').trim().toUpperCase() === 'S') continue;
                const qty = Math.abs(Number(line.total_art || 0));
                if (qty <= 0) continue;
                await adjustWarehouseStock(transaction, line.co_art, hdr.alm_dest, -qty);
                await adjustWarehouseStock(transaction, line.co_art, hdr.alm_tmp, qty);
            }

            await transaction.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                .query(`
                    UPDATE saTraslado
                    SET confirma = 0,
                        fec_conf = fecha,
                        co_us_mo = @co_us_mo,
                        co_sucu_mo = @co_sucu_mo,
                        fe_us_mo = GETDATE()
                    WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))
                `);

            await rebuildTrasladoCostosSafe(transaction, tras_num);

            await insertPistaSafe(transaction, {
                user: auditUser,
                sucu: sucuCode,
                tabla: 'saTraslado',
                rowguid: hdr.rowguid,
                tipoOp: 'M',
                campos: tras_num
            });

            await transaction.commit();
            console.log(`↩️ [TRASLADOS ALMACEN REVERSAR] ${tras_num}: ${hdr.alm_dest} -> ${hdr.alm_tmp} reversado por ${auditUser}.`);
            return res.status(200).json({
                success: true,
                message: `Confirmación del traslado ${String(tras_num).trim()} reversada a En Tránsito.`
            });
        } catch (err) {
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }
    } catch (error) {
        console.error('❌ [TRASLADOS ALMACEN REVERSAR ERROR]:', error.message);
        return res.status(500).json({
            success: false,
            message: error.message || `Error al reversar la confirmación del traslado ${tras_num}.`
        });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// POST /api/v1/traslados-almacen/:tras_num/anular — Anula traslado y revierte stock
// ────────────────────────────────────────────────────────────────────────────
router.post('/:tras_num/anular', async (req, res) => {
    const { tras_num } = req.params;
    const data = req.body || {};

    try {
        const pool = await resolvePool(req);

        const hdrRes = await pool.request()
            .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
            .query(`
                SELECT TOP 1 RTRIM(tras_num) AS tras_num,
                       RTRIM(alm_orig) AS alm_orig,
                       RTRIM(alm_tmp) AS alm_tmp,
                       RTRIM(ISNULL(alm_dest, '')) AS alm_dest,
                       confirma, anulado, rowguid
                FROM saTraslado
                WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))
            `);

        if (!hdrRes.recordset || hdrRes.recordset.length === 0) {
            return res.status(404).json({ success: false, message: `Traslado ${tras_num} no encontrado.` });
        }

        const hdr = hdrRes.recordset[0];
        if (hdr.anulado) {
            return res.status(200).json({ success: true, already_voided: true, message: `El traslado ${tras_num} ya está anulado.` });
        }

        const rengRes = await pool.request()
            .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
            .query(`
                SELECT r.co_art, r.total_art, RTRIM(ISNULL(a.tipo, 'V')) AS tipo_art
                FROM saTrasladoReng r
                LEFT JOIN saArticulo a ON r.co_art = a.co_art
                WHERE LTRIM(RTRIM(r.tras_num)) = LTRIM(RTRIM(@tras_num))
            `);
        const lines = rengRes.recordset || [];

        const { sucuCode, auditUser } = await resolveAuditBranchAndUser(pool, data, req, true);
        const reverseFromAlma = hdr.confirma ? hdr.alm_dest : hdr.alm_tmp;

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            for (const line of lines) {
                if (String(line.tipo_art || '').trim().toUpperCase() === 'S') continue;
                const qty = Math.abs(Number(line.total_art || 0));
                if (qty <= 0) continue;
                await adjustWarehouseStock(transaction, line.co_art, hdr.alm_orig, qty);
                if (reverseFromAlma) {
                    await adjustWarehouseStock(transaction, line.co_art, reverseFromAlma, -qty);
                }
            }

            await transaction.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                .query(`
                    UPDATE saTraslado
                    SET anulado = 1,
                        co_us_mo = @co_us_mo,
                        co_sucu_mo = @co_sucu_mo,
                        fe_us_mo = GETDATE()
                    WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))
                `);

            await rebuildTrasladoCostosSafe(transaction, tras_num);

            await insertPistaSafe(transaction, {
                user: auditUser,
                sucu: sucuCode,
                tabla: 'saTraslado',
                rowguid: hdr.rowguid,
                tipoOp: 'M',
                campos: tras_num
            });

            await transaction.commit();
            console.log(`✅ [TRASLADOS ALMACEN VOID] ${tras_num} anulado por ${auditUser}.`);
            return res.status(200).json({
                success: true,
                message: `Traslado ${String(tras_num).trim()} anulado con éxito.`
            });
        } catch (err) {
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }
    } catch (error) {
        console.error('❌ [TRASLADOS ALMACEN VOID ERROR]:', error.message);
        return res.status(500).json({
            success: false,
            message: error.message || `Error al anular el traslado ${tras_num}.`
        });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// DELETE /api/v1/traslados-almacen/:tras_num — Elimina traslado y revierte stock
// ────────────────────────────────────────────────────────────────────────────
router.delete('/:tras_num', async (req, res) => {
    const { tras_num } = req.params;

    try {
        const pool = await resolvePool(req);

        const hdrRes = await pool.request()
            .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
            .query(`
                SELECT TOP 1 RTRIM(tras_num) AS tras_num,
                       RTRIM(alm_orig) AS alm_orig,
                       RTRIM(alm_tmp) AS alm_tmp,
                       RTRIM(ISNULL(alm_dest, '')) AS alm_dest,
                       confirma, anulado, rowguid,
                       RTRIM(ISNULL(co_sucu_in, '01')) AS co_sucu_in
                FROM saTraslado
                WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))
            `);

        if (!hdrRes.recordset || hdrRes.recordset.length === 0) {
            return res.status(404).json({ success: false, message: `Traslado ${tras_num} no encontrado.` });
        }

        const hdr = hdrRes.recordset[0];
        const rengRes = await pool.request()
            .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
            .query(`
                SELECT r.co_art, r.total_art, RTRIM(ISNULL(a.tipo, 'V')) AS tipo_art
                FROM saTrasladoReng r
                LEFT JOIN saArticulo a ON r.co_art = a.co_art
                WHERE LTRIM(RTRIM(r.tras_num)) = LTRIM(RTRIM(@tras_num))
            `);
        const lines = rengRes.recordset || [];

        const auditData = {
            ...(req.query || {}),
            ...(req.body && typeof req.body === 'object' ? req.body : {}),
            branch_id: req.query?.sede || req.query?.branch_id || req.body?.branch_id
        };
        const { sucuCode, auditUser } = await resolveAuditBranchAndUser(pool, auditData, req, true);
        const reverseFromAlma = hdr.confirma ? hdr.alm_dest : hdr.alm_tmp;

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            if (!hdr.anulado) {
                for (const line of lines) {
                    if (String(line.tipo_art || '').trim().toUpperCase() === 'S') continue;
                    const qty = Math.abs(Number(line.total_art || 0));
                    if (qty <= 0) continue;
                    await adjustWarehouseStock(transaction, line.co_art, hdr.alm_orig, qty);
                    if (reverseFromAlma) {
                        await adjustWarehouseStock(transaction, line.co_art, reverseFromAlma, -qty);
                    }
                }
            }

            await transaction.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .query('DELETE FROM saTrasladoReng WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))');

            await transaction.request()
                .input('tras_num', sql.Char(20), padProfit(tras_num, 20))
                .query('DELETE FROM saTraslado WHERE LTRIM(RTRIM(tras_num)) = LTRIM(RTRIM(@tras_num))');

            await insertPistaSafe(transaction, {
                user: auditUser,
                sucu: sucuCode || hdr.co_sucu_in || '01',
                tabla: 'saTraslado',
                rowguid: hdr.rowguid,
                tipoOp: 'E',
                campos: tras_num
            });

            await transaction.commit();
            console.log(`🗑️ [TRASLADOS ALMACEN DELETE] ${tras_num} eliminado permanentemente por ${auditUser}.`);
            return res.status(200).json({
                success: true,
                message: `Traslado ${String(tras_num).trim()} eliminado permanentemente.`
            });
        } catch (err) {
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }
    } catch (error) {
        console.error('❌ [TRASLADOS ALMACEN DELETE ERROR]:', error.message);
        return res.status(500).json({
            success: false,
            message: error.message || `Error al eliminar traslado ${tras_num}.`
        });
    }
});

module.exports = router;
