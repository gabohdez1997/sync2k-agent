const express = require('express');
const router = express.Router();
const { sql, getPool, pgPool, getServers } = require('../db');
const { getProximoConsecutivo } = require('../helpers/consecutivos');

function padProfit(str, length) {
    if (!str) return ' '.repeat(length);
    const s = String(str).trim().substring(0, length);
    return s.padEnd(length, ' ');
}

async function resolveAjustesPool(req) {
    const servers = getServers();
    const requested = req.query.sede || req.query.branch_id || req.body?.branch_id;
    let srv = null;
    if (requested && requested !== 'all' && requested !== 'Todas') {
        srv = servers.find(s => s.id === requested || s.name === requested);
    }
    const targetId = srv ? srv.id : (requested && requested !== 'all' ? requested : servers[0]?.id);
    if (!targetId) {
        throw new Error('No hay sede disponible para consultar ajustes de inventario.');
    }
    return getPool(targetId, req.sqlAuth);
}

async function loadTiposAjusteMap(pool) {
    const res = await pool.request().query(`
        SELECT RTRIM(co_tipo) AS co_tipo,
               RTRIM(des_tipo) AS des_tipo,
               RTRIM(tipo_trans) AS tipo_trans
        FROM saTipoAjuste
        ORDER BY tipo_trans, co_tipo
    `);
    const list = res.recordset || [];
    const map = new Map();
    for (const row of list) {
        map.set(row.co_tipo, row);
    }
    return { list, map };
}

/**
 * Resuelve la sucursal de auditoría (saSucursal / profit_branch_codes) y el usuario Profit.
 */
async function resolveAuditBranchAndUser(pool, data, req, isUpdate = false) {
    let sucuCode = null;
    let rawSucu = isUpdate
        ? (data.co_sucu_mo || data.co_sucu_in || data.sucu_code)
        : (data.co_sucu_in || data.co_sucu_mo || data.sucu_code);
    if (Array.isArray(rawSucu)) rawSucu = rawSucu[0];
    if (rawSucu && typeof rawSucu === 'string' && rawSucu.trim()) {
        sucuCode = rawSucu.trim().split(',')[0].trim();
    }

    if (!sucuCode && data.branch_id && pgPool) {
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
            console.warn('[AJUSTES] Falló consulta de profit_branch_codes en PG:', ePg.message);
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
        console.warn('[AJUSTES] Falló verificación de sucursal en Profit:', eAuditCheck.message);
    }

    if (!sucuCode) sucuCode = '01';

    const rawUser = isUpdate
        ? (data.co_us_mo || data.co_us_in || data.profit_user || req.profitUser || req.sqlAuth?.user || 'PROFIT')
        : (data.co_us_in || data.co_us_mo || data.profit_user || req.profitUser || req.sqlAuth?.user || 'PROFIT');
    const auditUser = String(rawUser).trim().substring(0, 6).toUpperCase() || 'PROFIT';

    return { sucuCode, auditUser };
}

/**
 * Resuelve moneda y tasa de cambio BCV según configuración de Profit Plus.
 * Si el ajuste se registra explícitamente en BS, co_mone='BS' y tasa=1.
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

        const reqMone = String(data.co_mone || fallbackHeader?.co_mone || '').trim().toUpperCase();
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

        if (data.tasa && Number(data.tasa) > 0) {
            tasaDia = Number(data.tasa);
        }
        const finalMone = reqMone ? String(data.co_mone || fallbackHeader?.co_mone).trim() : usdCode;
        return { coMone: finalMone, tasaDia };
    } catch (eTasa) {
        console.warn('[AJUSTES] Error al consultar moneda/tasa:', eTasa.message);
        return { coMone: String(data.co_mone || usdCode).trim() || usdCode, tasaDia };
    }
}

/**
 * Resuelve el código de tipo de ajuste (saTipoAjuste.co_tipo) e indica si es salida por renglón.
 */
function resolveLineTipo(reng, defaultCoTipo, defaultIsSalida, tiposMap) {
    const lineTipoRaw = String(
        reng.co_tipo ||
        (String(reng.tipo || '').toUpperCase() === 'SAL'
            ? '02'
            : String(reng.tipo || '').toUpperCase() === 'ENT'
                ? '01'
                : '') ||
        defaultCoTipo
    ).trim();

    const mapped = tiposMap.get(lineTipoRaw);
    if (mapped) {
        return {
            coTipo: mapped.co_tipo,
            isSalida: mapped.tipo_trans === '1'
        };
    }

    if (lineTipoRaw === '01' || lineTipoRaw === '02') {
        return { coTipo: lineTipoRaw, isSalida: lineTipoRaw === '02' };
    }

    return { coTipo: defaultCoTipo, isSalida: defaultIsSalida };
}

/**
 * Valida dentro de la transacción que las salidas netas por (co_art, co_alma) no excedan el stock disponible (ACT - COM).
 * Los artículos tipo 'S' (Servicios) quedan exentos.
 */
async function validateSalidaStockInTransaction(transaction, resolvedLines, allowNegativeStock = false) {
    if (allowNegativeStock) return;

    const netMovement = new Map();
    for (const line of resolvedLines) {
        if (line.qty <= 0) continue;
        const art = line.coArtClean.toUpperCase();
        const alma = line.coAlmaClean.toUpperCase();
        const key = `${art}|${alma}`;
        if (!netMovement.has(key)) {
            netMovement.set(key, { co_art: art, co_alma: alma, art_des: line.artDes || art, netDelta: 0 });
        }
        const entry = netMovement.get(key);
        entry.netDelta += line.isSalida ? -line.qty : line.qty;
    }

    const salidaChecks = Array.from(netMovement.values()).filter(x => x.netDelta < 0);
    if (salidaChecks.length === 0) return;

    const uniqueArts = [...new Set(salidaChecks.map(x => x.co_art))];
    const reqStock = new sql.Request(transaction);
    const placeholders = uniqueArts.map((code, idx) => {
        const p = `stk_art_${idx}`;
        reqStock.input(p, sql.Char(30), padProfit(code, 30));
        return `@${p}`;
    }).join(', ');

    const resStock = await reqStock.query(`
        SELECT
            LTRIM(RTRIM(a.co_art)) AS co_art,
            LTRIM(RTRIM(a.art_des)) AS art_des,
            LTRIM(RTRIM(a.tipo)) AS tipo_art,
            LTRIM(RTRIM(s.co_alma)) AS co_alma,
            ISNULL(SUM(CASE WHEN RTRIM(s.tipo) = 'ACT' THEN s.stock ELSE 0 END), 0) -
            ISNULL(SUM(CASE WHEN RTRIM(s.tipo) = 'COM' THEN s.stock ELSE 0 END), 0) AS stock_disponible
        FROM saArticulo a
        LEFT JOIN saStockAlmacen s ON a.co_art = s.co_art
        WHERE a.co_art IN (${placeholders})
        GROUP BY a.co_art, a.art_des, a.tipo, s.co_alma
    `);

    const artTipoMap = new Map();
    const stockMap = new Map();
    for (const row of (resStock.recordset || [])) {
        const art = String(row.co_art || '').trim().toUpperCase();
        const alma = String(row.co_alma || '').trim().toUpperCase();
        artTipoMap.set(art, {
            tipo_art: String(row.tipo_art || '').trim().toUpperCase(),
            art_des: String(row.art_des || '').trim()
        });
        if (alma) {
            stockMap.set(`${art}|${alma}`, Number(row.stock_disponible || 0));
        }
    }

    const errors = [];
    for (const chk of salidaChecks) {
        const info = artTipoMap.get(chk.co_art);
        if (info?.tipo_art === 'S') continue;
        const requestedOut = Math.abs(chk.netDelta);
        const available = stockMap.get(`${chk.co_art}|${chk.co_alma}`) || 0;
        if (available + 0.0001 < requestedOut) {
            const label = info?.art_des || chk.art_des;
            errors.push(`"${label}" (${chk.co_art}) en almacén "${chk.co_alma}": disponible ${available.toFixed(2)}, salida solicitada ${requestedOut.toFixed(2)}.`);
        }
    }

    if (errors.length > 0) {
        throw new Error(`Stock insuficiente para ajuste de salida:\n${errors.join('\n')}`);
    }
}

/**
 * Valida y asegura que la unidad de medida y la asociación saArtUnidad existan en la BD
 * para evitar el error FK_saAjusteReng_saArtUnidad.
 */
async function resolveAndEnsureArtUnidad(pool, co_art, requestedUni, auditUser, sucuCode) {
    const cleanArt = String(co_art || '').trim();
    if (!cleanArt) return '01';

    if (requestedUni) {
        const cleanUni = String(requestedUni).trim();
        try {
            const directCheck = await pool.request()
                .input('art', sql.Char(30), padProfit(cleanArt, 30))
                .input('uni', sql.Char(6), padProfit(cleanUni, 6))
                .query('SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saArtUnidad WHERE LTRIM(RTRIM(co_art)) = LTRIM(RTRIM(@art)) AND LTRIM(RTRIM(co_uni)) = LTRIM(RTRIM(@uni))');
            if (directCheck.recordset && directCheck.recordset.length > 0 && directCheck.recordset[0].co_uni) {
                return directCheck.recordset[0].co_uni.trim();
            }
        } catch (e) {}

        try {
            const desUniCheck = await pool.request()
                .input('des', sql.VarChar(60), cleanUni)
                .query('SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saUnidad WHERE LTRIM(RTRIM(des_uni)) = LTRIM(RTRIM(@des)) OR LTRIM(RTRIM(co_uni)) = LTRIM(RTRIM(@des))');
            if (desUniCheck.recordset && desUniCheck.recordset.length > 0 && desUniCheck.recordset[0].co_uni) {
                const codeFromDes = desUniCheck.recordset[0].co_uni.trim();
                const checkWithCode = await pool.request()
                    .input('art', sql.Char(30), padProfit(cleanArt, 30))
                    .input('uni', sql.Char(6), padProfit(codeFromDes, 6))
                    .query('SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saArtUnidad WHERE LTRIM(RTRIM(co_art)) = LTRIM(RTRIM(@art)) AND LTRIM(RTRIM(co_uni)) = LTRIM(RTRIM(@uni))');
                if (checkWithCode.recordset && checkWithCode.recordset.length > 0 && checkWithCode.recordset[0].co_uni) {
                    return checkWithCode.recordset[0].co_uni.trim();
                }
            }
        } catch (e) {}
    }

    try {
        const artUniRes = await pool.request()
            .input('art', sql.Char(30), padProfit(cleanArt, 30))
            .query('SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saArtUnidad WHERE LTRIM(RTRIM(co_art)) = LTRIM(RTRIM(@art)) ORDER BY uni_principal DESC');
        if (artUniRes.recordset && artUniRes.recordset.length > 0 && artUniRes.recordset[0].co_uni) {
            return artUniRes.recordset[0].co_uni.trim();
        }
    } catch (e) {}

    let targetUni = '01';
    try {
        const defUniRes = await pool.request().query("SELECT TOP 1 RTRIM(co_uni) as co_uni FROM saUnidad ORDER BY CASE WHEN RTRIM(co_uni) = '01' THEN 0 WHEN RTRIM(co_uni) = 'UND' THEN 1 ELSE 2 END, co_uni");
        if (defUniRes.recordset && defUniRes.recordset.length > 0 && defUniRes.recordset[0].co_uni) {
            targetUni = defUniRes.recordset[0].co_uni.trim();
        } else {
            await pool.request()
                .input('user', sql.Char(6), padProfit(auditUser || 'PROFIT', 6))
                .input('sucu', sql.Char(6), padProfit(sucuCode || '01', 6))
                .query(`
                    INSERT INTO saUnidad (co_uni, des_uni, co_us_in, fe_us_in, co_sucu_in, rowguid)
                    VALUES ('01', 'UNIDAD', @user, GETDATE(), @sucu, NEWID())
                `);
            targetUni = '01';
        }
    } catch (e) {
        targetUni = '01';
    }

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
    } catch (eInsert) {
        console.warn(`[AJUSTES] No se pudo auto-insertar saArtUnidad para ${cleanArt}:`, eInsert.message);
    }

    return targetUni;
}

// ────────────────────────────────────────────────────────────────────────────
// GET /api/v1/ajustes/tipos — Tipos nativos de ajuste (saTipoAjuste)
// ────────────────────────────────────────────────────────────────────────────
router.get('/tipos', async (req, res) => {
    try {
        const pool = await resolveAjustesPool(req);
        const { list } = await loadTiposAjusteMap(pool);
        return res.status(200).json({ success: true, data: list });
    } catch (error) {
        console.error('[AJUSTES /tipos ERROR]:', error.message);
        return res.status(500).json({ success: false, message: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// GET /api/v1/ajustes — Listado paginado de ajustes de inventario
// ────────────────────────────────────────────────────────────────────────────
router.get('/', async (req, res) => {
    try {
        const pool = await resolveAjustesPool(req);
        const page = Math.max(1, parseInt(req.query.page, 10) || 1);
        const limit = Math.min(100, Math.max(1, parseInt(req.query.limit, 10) || 20));
        const offset = (page - 1) * limit;

        const search = String(req.query.search || '').trim();
        const tipo = String(req.query.tipo || 'ALL').trim().toUpperCase();
        const estatus = String(req.query.estatus || 'all').trim().toLowerCase();
        const fechaDesde = String(req.query.fecha_desde || '').trim();
        const fechaHasta = String(req.query.fecha_hasta || '').trim();
        const coUsIn = String(req.query.co_us_in || '').trim();

        const bindBaseParams = (request) => {
            const whereClauses = ['1=1'];
            if (search) {
                request.input('search', sql.VarChar(120), `%${search}%`);
                whereClauses.push(`(
                    a.ajue_num LIKE @search
                    OR ISNULL(a.motivo, '') LIKE @search
                    OR a.co_us_in LIKE @search
                    OR EXISTS (
                        SELECT 1 FROM saAjusteReng rx
                        LEFT JOIN saArticulo ax ON rx.co_art = ax.co_art
                        WHERE rx.ajue_num = a.ajue_num
                          AND (rx.co_art LIKE @search OR ISNULL(ax.art_des, '') LIKE @search)
                    )
                )`);
            }
            if (fechaDesde) {
                request.input('fecha_desde', sql.SmallDateTime, `${fechaDesde} 00:00:00`);
                whereClauses.push('a.fecha >= @fecha_desde');
            }
            if (fechaHasta) {
                request.input('fecha_hasta', sql.SmallDateTime, fechaHasta.includes(':') ? fechaHasta : `${fechaHasta} 23:59:59`);
                whereClauses.push('a.fecha <= @fecha_hasta');
            }
            if (coUsIn) {
                request.input('co_us_in', sql.VarChar(10), coUsIn);
                whereClauses.push('UPPER(LTRIM(RTRIM(a.co_us_in))) = UPPER(LTRIM(RTRIM(@co_us_in)))');
            }
            return whereClauses.join(' AND ');
        };

        const reqData = pool.request();
        const baseWhereData = bindBaseParams(reqData);
        const listFilters = [];
        if (estatus === 'active') listFilters.push('anulado = 0');
        else if (estatus === 'voided') listFilters.push('anulado = 1');

        if (tipo && tipo !== 'ALL' && ['ENT', 'SAL', 'MIX'].includes(tipo)) {
            reqData.input('tipo_filter', sql.VarChar(4), tipo);
            listFilters.push('tipo_resumen = @tipo_filter');
        }
        const listWhere = listFilters.length ? listFilters.join(' AND ') : '1=1';

        const reqMetrics = pool.request();
        const baseWhereMetrics = bindBaseParams(reqMetrics);

        const ctePrefix = (baseWhere) => `
            WITH AdjSummary AS (
                SELECT
                    RTRIM(a.ajue_num) AS ajue_num,
                    a.fecha,
                    RTRIM(ISNULL(a.motivo, '')) AS motivo,
                    RTRIM(a.co_mone) AS co_mone,
                    a.tasa,
                    a.anulado,
                    RTRIM(a.co_us_in) AS co_us_in,
                    RTRIM(ISNULL(a.co_sucu_in, '')) AS co_sucu_in,
                    a.fe_us_in,
                    a.fe_us_mo,
                    COUNT(r.reng_num) AS renglones_count,
                    MAX(CASE WHEN RTRIM(ISNULL(t.tipo_trans, CASE WHEN RTRIM(r.co_tipo) = '02' THEN '1' ELSE '0' END)) = '0' THEN 1 ELSE 0 END) AS has_ent,
                    MAX(CASE WHEN RTRIM(ISNULL(t.tipo_trans, CASE WHEN RTRIM(r.co_tipo) = '02' THEN '1' ELSE '0' END)) = '1' THEN 1 ELSE 0 END) AS has_sal,
                    ISNULL(SUM(CASE WHEN RTRIM(ISNULL(t.tipo_trans, CASE WHEN RTRIM(r.co_tipo) = '02' THEN '1' ELSE '0' END)) = '0' THEN r.total_art ELSE 0 END), 0) AS total_unidades_ent,
                    ISNULL(SUM(CASE WHEN RTRIM(ISNULL(t.tipo_trans, CASE WHEN RTRIM(r.co_tipo) = '02' THEN '1' ELSE '0' END)) = '1' THEN r.total_art ELSE 0 END), 0) AS total_unidades_sal,
                    ISNULL(SUM(r.total_art * r.cost_unit), 0) AS total_costo
                FROM saAjuste a
                LEFT JOIN saAjusteReng r ON a.ajue_num = r.ajue_num
                LEFT JOIN saTipoAjuste t ON r.co_tipo = t.co_tipo
                WHERE ${baseWhere}
                GROUP BY a.ajue_num, a.fecha, a.motivo, a.co_mone, a.tasa, a.anulado, a.co_us_in, a.co_sucu_in, a.fe_us_in, a.fe_us_mo
            ),
            TypedAdj AS (
                SELECT *,
                    CASE
                        WHEN has_ent = 1 AND has_sal = 1 THEN 'MIX'
                        WHEN has_sal = 1 THEN 'SAL'
                        ELSE 'ENT'
                    END AS tipo_resumen
                FROM AdjSummary
            )
        `;

        const [resList, resMetrics] = await Promise.all([
            reqData.query(`
                ${ctePrefix(baseWhereData)}
                SELECT *,
                    COUNT(*) OVER() AS total_filtered,
                    ISNULL(
                        STUFF((
                            SELECT DISTINCT ', ' + RTRIM(r2.co_alma)
                            FROM saAjusteReng r2
                            WHERE LTRIM(RTRIM(r2.ajue_num)) = TypedAdj.ajue_num
                            FOR XML PATH(''), TYPE
                        ).value('.', 'NVARCHAR(MAX)'), 1, 2, ''),
                        ''
                    ) AS almacenes
                FROM TypedAdj
                WHERE ${listWhere}
                ORDER BY fe_us_in DESC, ajue_num DESC
                OFFSET ${offset} ROWS FETCH NEXT ${limit} ROWS ONLY
            `),
            reqMetrics.query(`
                ${ctePrefix(baseWhereMetrics)}
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN anulado = 0 AND tipo_resumen = 'ENT' THEN 1 ELSE 0 END) AS entradas,
                    SUM(CASE WHEN anulado = 0 AND tipo_resumen = 'SAL' THEN 1 ELSE 0 END) AS salidas,
                    SUM(CASE WHEN anulado = 0 AND tipo_resumen = 'MIX' THEN 1 ELSE 0 END) AS mixtos,
                    SUM(CASE WHEN anulado = 1 THEN 1 ELSE 0 END) AS anulados
                FROM TypedAdj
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
                entradas: Number(mRow.entradas || 0),
                salidas: Number(mRow.salidas || 0),
                mixtos: Number(mRow.mixtos || 0),
                salidas_mixtos: Number(mRow.salidas || 0) + Number(mRow.mixtos || 0),
                anulados: Number(mRow.anulados || 0)
            }
        });
    } catch (error) {
        console.error('[AJUSTES GET / ERROR]:', error.message);
        return res.status(500).json({ success: false, message: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// GET /api/v1/ajustes/:ajue_num — Detalle completo de un ajuste
// ────────────────────────────────────────────────────────────────────────────
router.get('/:ajue_num', async (req, res) => {
    try {
        const ajueNum = String(req.params.ajue_num || '').trim();
        if (!ajueNum) {
            return res.status(400).json({ success: false, message: 'El número de ajuste es requerido.' });
        }

        const pool = await resolveAjustesPool(req);
        const resHeader = await pool.request()
            .input('ajue_num', sql.VarChar(20), ajueNum)
            .query(`
                SELECT TOP 1
                    RTRIM(ajue_num) AS ajue_num,
                    fecha,
                    RTRIM(ISNULL(motivo, '')) AS motivo,
                    RTRIM(co_mone) AS co_mone,
                    tasa,
                    anulado,
                    RTRIM(ISNULL(co_invfisico, '')) AS co_invfisico,
                    RTRIM(co_us_in) AS co_us_in,
                    RTRIM(ISNULL(co_sucu_in, '')) AS co_sucu_in,
                    fe_us_in,
                    RTRIM(co_us_mo) AS co_us_mo,
                    RTRIM(ISNULL(co_sucu_mo, '')) AS co_sucu_mo,
                    fe_us_mo
                FROM saAjuste
                WHERE LTRIM(RTRIM(ajue_num)) = LTRIM(RTRIM(@ajue_num))
            `);

        if (!resHeader.recordset || resHeader.recordset.length === 0) {
            return res.status(404).json({ success: false, message: `Ajuste ${ajueNum} no encontrado.` });
        }

        const resRengs = await pool.request()
            .input('ajue_num', sql.VarChar(20), ajueNum)
            .query(`
                SELECT
                    r.reng_num,
                    RTRIM(r.co_tipo) AS co_tipo,
                    RTRIM(ISNULL(t.des_tipo, CASE WHEN RTRIM(r.co_tipo) = '02' THEN 'Salida' ELSE 'Entrada' END)) AS des_tipo,
                    RTRIM(ISNULL(t.tipo_trans, CASE WHEN RTRIM(r.co_tipo) = '02' THEN '1' ELSE '0' END)) AS tipo_trans,
                    RTRIM(r.co_art) AS co_art,
                    RTRIM(ISNULL(a.art_des, r.co_art)) AS art_des,
                    RTRIM(ISNULL(a.tipo, 'V')) AS tipo_art,
                    RTRIM(r.co_alma) AS co_alma,
                    RTRIM(ISNULL(alm.des_alma, r.co_alma)) AS des_alma,
                    RTRIM(r.co_uni) AS co_uni,
                    RTRIM(ISNULL(u.des_uni, r.co_uni)) AS des_uni,
                    r.total_art,
                    r.cost_unit
                FROM saAjusteReng r
                LEFT JOIN saTipoAjuste t ON r.co_tipo = t.co_tipo
                LEFT JOIN saArticulo a ON r.co_art = a.co_art
                LEFT JOIN saAlmacen alm ON r.co_alma = alm.co_alma
                LEFT JOIN saUnidad u ON r.co_uni = u.co_uni
                WHERE LTRIM(RTRIM(r.ajue_num)) = LTRIM(RTRIM(@ajue_num))
                ORDER BY r.reng_num ASC
            `);

        const renglones = resRengs.recordset || [];
        const hasEnt = renglones.some(r => r.tipo_trans === '0');
        const hasSal = renglones.some(r => r.tipo_trans === '1');
        const tipoResumen = hasEnt && hasSal ? 'MIX' : hasSal ? 'SAL' : 'ENT';

        return res.status(200).json({
            success: true,
            data: {
                ...resHeader.recordset[0],
                tipo_resumen: tipoResumen,
                renglones
            }
        });
    } catch (error) {
        console.error('[AJUSTES GET /:ajue_num ERROR]:', error.message);
        return res.status(500).json({ success: false, message: error.message });
    }
});

/**
 * POST /api/v1/ajustes
 * Registra un Ajuste de Inventario en Profit Plus (Entrada '01', Salida '02' o Mixto por renglón)
 */
router.post('/', async (req, res) => {
    const data = req.body;
    console.log('[AJUSTES HIT] Creando ajuste de inventario:', JSON.stringify({
        branch_id: data.branch_id,
        tipo: data.tipo,
        motivo: data.motivo,
        renglones_count: data.renglones?.length
    }));

    if (!data.renglones || !Array.isArray(data.renglones) || data.renglones.length === 0) {
        return res.status(400).json({ success: false, message: 'Debe incluir al menos un renglón de artículo para el ajuste.' });
    }

    try {
        const pool = await resolveAjustesPool(req);

        // 0. Verificar si todos los artículos existen en saArticulo
        const artNamesMap = new Map();
        for (const reng of data.renglones) {
            const coArtTrim = String(reng.co_art || '').trim();
            if (!coArtTrim) continue;

            const artCheckRes = await pool.request()
                .input('co_art_val', sql.Char(30), padProfit(coArtTrim, 30))
                .query('SELECT TOP 1 co_art, RTRIM(art_des) as art_des FROM saArticulo WHERE LTRIM(RTRIM(co_art)) = LTRIM(RTRIM(@co_art_val))');

            if (!artCheckRes.recordset || artCheckRes.recordset.length === 0) {
                const artName = reng.art_des ? ` (${String(reng.art_des).trim()})` : '';
                return res.status(400).json({
                    success: false,
                    message: `El artículo "${coArtTrim}"${artName} no existe en el catálogo de inventario de esta sede.`
                });
            }
            artNamesMap.set(coArtTrim.toUpperCase(), artCheckRes.recordset[0].art_des);
        }

        const { map: tiposMap } = await loadTiposAjusteMap(pool);
        const defaultIsSalida = String(data.tipo || '').toUpperCase() === 'SAL' || String(data.co_tipo || '').trim() === '02';
        const defaultCoTipo = defaultIsSalida ? '02' : '01';

        const { sucuCode, auditUser } = await resolveAuditBranchAndUser(pool, data, req, false);

        // 1. Obtener próximo consecutivo para AJUSTE
        let ajueNum = null;
        try {
            const corrRes = await getProximoConsecutivo({
                runner: pool,
                co_tipo_serie: 'AJUSTE',
                co_sucur: sucuCode || '01'
            });
            ajueNum = corrRes.docNum;
            console.log(`✨ [AJUSTES] Nuevo número generado para Ajuste: ${ajueNum} (Prefijo: '${corrRes.prefijo}', ProxN: ${corrRes.proxN})`);
        } catch (eCorr) {
            console.error('[AJUSTES] Error al generar correlativo:', eCorr.message);
        }

        if (!ajueNum) {
            return res.status(400).json({
                success: false,
                message: 'No se pudo generar el consecutivo para el ajuste de inventario en Profit Plus.'
            });
        }

        // 2. Obtener Moneda y Tasa
        const { coMone, tasaDia } = await resolveCurrencyAndRate(pool, data);

        const today = new Date();
        const motivoText = (data.motivo || (defaultIsSalida ? 'Ajuste de Salida de Inventario' : 'Ajuste de Entrada de Inventario')).substring(0, 80);

        // Pre-resolver unidades y tipos por renglón
        const preparedLines = [];
        for (const reng of data.renglones) {
            const qty = Math.abs(Number(reng.total_art || 0));
            if (qty <= 0) continue;
            const coArtClean = String(reng.co_art || '').trim();
            const coAlmaClean = String(reng.co_alma || '01').trim();
            const resolvedUni = await resolveAndEnsureArtUnidad(pool, coArtClean, reng.co_uni, auditUser, sucuCode);
            const { coTipo, isSalida } = resolveLineTipo(reng, defaultCoTipo, defaultIsSalida, tiposMap);
            preparedLines.push({
                coArtClean,
                coAlmaClean,
                artDes: reng.art_des || artNamesMap.get(coArtClean.toUpperCase()) || coArtClean,
                coUni: resolvedUni || 'UND',
                coTipo,
                isSalida,
                qty,
                costUnit: Math.max(0, Number(reng.cost_unit || 0))
            });
        }

        if (preparedLines.length === 0) {
            return res.status(400).json({ success: false, message: 'No hay renglones válidos con cantidad mayor a cero.' });
        }

        // 3. Transacción de escritura
        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            await validateSalidaStockInTransaction(transaction, preparedLines, Boolean(data.allow_negative_stock));

            const ajueGuidRes = await transaction.request().query('SELECT NEWID() AS guid');
            const ajueGuid = ajueGuidRes.recordset[0].guid;

            await transaction.request()
                .input('ajue_num', sql.Char(20), padProfit(ajueNum, 20))
                .input('fecha', sql.SmallDateTime, today)
                .input('motivo', sql.VarChar(80), motivoText)
                .input('co_mone', sql.Char(6), padProfit(coMone, 6))
                .input('tasa', sql.Decimal(21, 8), tasaDia)
                .input('seriales_s', sql.Int, null)
                .input('seriales_e', sql.Int, null)
                .input('anulado', sql.Bit, 0)
                .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                .input('rowguid', sql.UniqueIdentifier, ajueGuid)
                .query(`
                    INSERT INTO saAjuste (
                        ajue_num, fecha, motivo, co_mone, tasa, seriales_s, seriales_e, anulado,
                        co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                    ) VALUES (
                        @ajue_num, @fecha, @motivo, @co_mone, @tasa, @seriales_s, @seriales_e, @anulado,
                        @co_us_in, @co_sucu_in, GETDATE(), @co_us_mo, @co_sucu_mo, GETDATE(), @rowguid
                    )
                `);

            let rengNum = 1;
            let hasEnt = false;
            let hasSal = false;
            for (const line of preparedLines) {
                if (line.isSalida) hasSal = true;
                else hasEnt = true;

                const coArt = padProfit(line.coArtClean, 30);
                const coAlma = padProfit(line.coAlmaClean, 6);
                const coUni = padProfit(line.coUni, 6);

                const rengGuidRes = await transaction.request().query('SELECT NEWID() AS guid');
                const rengGuid = rengGuidRes.recordset[0].guid;

                await transaction.request()
                    .input('ajue_num', sql.Char(20), padProfit(ajueNum, 20))
                    .input('reng_num', sql.Int, rengNum)
                    .input('co_tipo', sql.Char(6), padProfit(line.coTipo, 6))
                    .input('co_art', sql.Char(30), coArt)
                    .input('co_alma', sql.Char(6), coAlma)
                    .input('co_uni', sql.Char(6), coUni)
                    .input('sco_uni', sql.Char(6), null)
                    .input('total_art', sql.Decimal(18, 5), line.qty)
                    .input('stotal_art', sql.Decimal(18, 5), 0)
                    .input('cost_unit', sql.Decimal(18, 5), line.costUnit)
                    .input('lote_asignado', sql.Bit, 0)
                    .input('costo_adi1', sql.Decimal(18, 5), 0)
                    .input('costo_adi2', sql.Decimal(18, 5), 0)
                    .input('costo_adi3', sql.Decimal(18, 5), 0)
                    .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                    .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                    .input('rowguid', sql.UniqueIdentifier, rengGuid)
                    .query(`
                        INSERT INTO saAjusteReng (
                            ajue_num, reng_num, co_tipo, co_art, co_alma, co_uni, sco_uni,
                            total_art, stotal_art, cost_unit, lote_asignado,
                            costo_adi1, costo_adi2, costo_adi3,
                            co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                        ) VALUES (
                            @ajue_num, @reng_num, @co_tipo, @co_art, @co_alma, @co_uni, @sco_uni,
                            @total_art, @stotal_art, @cost_unit, @lote_asignado,
                            @costo_adi1, @costo_adi2, @costo_adi3,
                            @co_us_in, @co_sucu_in, GETDATE(), @co_us_mo, @co_sucu_mo, GETDATE(), @rowguid
                        )
                    `);

                const stockFactor = line.isSalida ? -line.qty : line.qty;
                await transaction.request()
                    .input('co_art_stk', sql.Char(30), coArt)
                    .input('co_alma_stk', sql.Char(6), coAlma)
                    .input('qty_stk', sql.Decimal(18, 5), stockFactor)
                    .query(`
                        UPDATE saStockAlmacen
                        SET stock = stock + @qty_stk
                        WHERE co_art = @co_art_stk AND co_alma = @co_alma_stk AND LTRIM(RTRIM(tipo)) = 'ACT';

                        IF @@ROWCOUNT = 0
                        BEGIN
                            INSERT INTO saStockAlmacen (co_art, co_alma, tipo, stock)
                            VALUES (@co_art_stk, @co_alma_stk, 'ACT', CASE WHEN @qty_stk < 0 THEN 0 ELSE @qty_stk END);
                        END
                    `);

                rengNum++;
            }

            await transaction.commit();
            const tipoResumen = hasEnt && hasSal ? 'MIX' : hasSal ? 'SAL' : 'ENT';
            console.log(`✅ [AJUSTES SUCCESS] Ajuste de inventario ${ajueNum} (${tipoResumen}) creado exitosamente.`);
            return res.status(200).json({
                success: true,
                message: `Ajuste de inventario ${ajueNum} registrado con éxito.`,
                ajue_num: ajueNum,
                tipo: tipoResumen
            });

        } catch (err) {
            console.error('❌ [AJUSTES DETALLE ERROR REAL]:', err);
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }
    } catch (error) {
        console.error('❌ [AJUSTES ERROR CRÍTICO]:', error.message || error);
        return res.status(500).json({
            success: false,
            message: error.message || 'Error al registrar el ajuste de inventario en Profit Plus.',
            error: error.message
        });
    }
});

/**
 * POST /api/v1/ajustes/:ajue_num/anular
 * Anula un Ajuste de Inventario en Profit Plus y revierte el stock.
 */
router.post('/:ajue_num/anular', async (req, res) => {
    const { ajue_num } = req.params;

    if (!ajue_num) {
        return res.status(400).json({ success: false, message: 'El número de ajuste es requerido.' });
    }

    try {
        const pool = await resolveAjustesPool(req);

        const ajueRes = await pool.request()
            .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
            .query('SELECT TOP 1 ajue_num, anulado, fe_us_in FROM saAjuste WHERE LTRIM(RTRIM(ajue_num)) = LTRIM(RTRIM(@ajue_num))');

        if (!ajueRes.recordset || ajueRes.recordset.length === 0) {
            return res.status(404).json({ success: false, message: `El ajuste ${ajue_num} no fue encontrado en Profit Plus.` });
        }

        const ajueHeader = ajueRes.recordset[0];
        if (ajueHeader.anulado) {
            return res.status(200).json({ success: true, already_voided: true, message: `El ajuste ${ajue_num} ya se encuentra anulado en Profit Plus.` });
        }

        const rengRes = await pool.request()
            .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
            .query(`
                SELECT r.co_tipo, r.co_art, r.co_alma, r.total_art,
                       RTRIM(ISNULL(t.tipo_trans, CASE WHEN RTRIM(r.co_tipo) = '02' THEN '1' ELSE '0' END)) AS tipo_trans
                FROM saAjusteReng r
                LEFT JOIN saTipoAjuste t ON r.co_tipo = t.co_tipo
                WHERE LTRIM(RTRIM(r.ajue_num)) = LTRIM(RTRIM(@ajue_num))
            `);

        const renglones = rengRes.recordset || [];

        const rawUser = req.body.co_us_in || req.body.profit_user || req.profitUser || req.sqlAuth?.user || 'PROFIT';
        const auditUser = String(rawUser).trim().substring(0, 6).toUpperCase() || 'PROFIT';

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            for (const reng of renglones) {
                const isSalida = String(reng.tipo_trans || '').trim() === '1';
                const qty = Math.abs(Number(reng.total_art || 0));
                const revertFactor = isSalida ? qty : -qty;

                await transaction.request()
                    .input('co_art_stk', sql.Char(30), padProfit(reng.co_art, 30))
                    .input('co_alma_stk', sql.Char(6), padProfit(reng.co_alma, 6))
                    .input('qty_stk', sql.Decimal(18, 5), revertFactor)
                    .query(`
                        UPDATE saStockAlmacen
                        SET stock = stock + @qty_stk
                        WHERE co_art = @co_art_stk AND co_alma = @co_alma_stk AND LTRIM(RTRIM(tipo)) = 'ACT';
                    `);
            }

            await transaction.request()
                .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
                .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                .query(`
                    UPDATE saAjuste
                    SET anulado = 1, fe_us_mo = GETDATE(), co_us_mo = @co_us_mo
                    WHERE LTRIM(RTRIM(ajue_num)) = LTRIM(RTRIM(@ajue_num))
                `);

            await transaction.commit();
            console.log(`✅ [AJUSTES VOID SUCCESS] Ajuste ${ajue_num} anulado correctamente y stock revertido.`);
            return res.status(200).json({
                success: true,
                message: `Ajuste ${ajue_num} anulado con éxito.`
            });

        } catch (err) {
            console.error('❌ [AJUSTES VOID ERROR REAL]:', err);
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }

    } catch (error) {
        console.error('❌ [AJUSTES VOID CRITICAL]:', error.message || error);
        return res.status(500).json({
            success: false,
            message: error.message || `Error al anular el ajuste de inventario ${ajue_num}.`,
            error: error.message
        });
    }
});

/**
 * DELETE /api/v1/ajustes/:ajue_num
 * Elimina permanentemente un Ajuste de Inventario en Profit Plus y revierte el stock si no estaba anulado.
 */
router.delete('/:ajue_num', async (req, res) => {
    const { ajue_num } = req.params;

    if (!ajue_num) {
        return res.status(400).json({ success: false, message: 'El número de ajuste es requerido.' });
    }

    try {
        const pool = await resolveAjustesPool(req);

        const ajueRes = await pool.request()
            .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
            .query(`
                SELECT TOP 1 RTRIM(ajue_num) AS ajue_num, anulado, rowguid,
                       RTRIM(ISNULL(co_us_in, '')) AS co_us_in,
                       RTRIM(ISNULL(co_sucu_in, '')) AS co_sucu_in
                FROM saAjuste
                WHERE LTRIM(RTRIM(ajue_num)) = LTRIM(RTRIM(@ajue_num))
            `);

        if (!ajueRes.recordset || ajueRes.recordset.length === 0) {
            return res.status(404).json({
                success: false,
                message: `El ajuste ${ajue_num} no fue encontrado en Profit Plus.`
            });
        }

        const ajueHeader = ajueRes.recordset[0];

        const rengRes = await pool.request()
            .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
            .query(`
                SELECT r.co_tipo, r.co_art, r.co_alma, r.total_art,
                       RTRIM(ISNULL(t.tipo_trans, CASE WHEN RTRIM(r.co_tipo) = '02' THEN '1' ELSE '0' END)) AS tipo_trans
                FROM saAjusteReng r
                LEFT JOIN saTipoAjuste t ON r.co_tipo = t.co_tipo
                WHERE LTRIM(RTRIM(r.ajue_num)) = LTRIM(RTRIM(@ajue_num))
            `);

        const renglones = rengRes.recordset || [];
        const auditData = {
            ...(req.query || {}),
            ...(req.body && typeof req.body === 'object' ? req.body : {}),
            branch_id: req.query?.sede || req.query?.branch_id || req.body?.branch_id
        };
        const { sucuCode, auditUser } = await resolveAuditBranchAndUser(pool, auditData, req, true);

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            if (!ajueHeader.anulado) {
                for (const reng of renglones) {
                    const isSalida = String(reng.tipo_trans || '').trim() === '1';
                    const qty = Math.abs(Number(reng.total_art || 0));
                    const revertFactor = isSalida ? qty : -qty;

                    await transaction.request()
                        .input('co_art_stk', sql.Char(30), padProfit(reng.co_art, 30))
                        .input('co_alma_stk', sql.Char(6), padProfit(reng.co_alma, 6))
                        .input('qty_stk', sql.Decimal(18, 5), revertFactor)
                        .query(`
                            UPDATE saStockAlmacen
                            SET stock = stock + @qty_stk
                            WHERE co_art = @co_art_stk AND co_alma = @co_alma_stk AND LTRIM(RTRIM(tipo)) = 'ACT';
                        `);
                }
            }

            await transaction.request()
                .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
                .query('DELETE FROM saAjusteReng WHERE LTRIM(RTRIM(ajue_num)) = LTRIM(RTRIM(@ajue_num))');

            await transaction.request()
                .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
                .query('DELETE FROM saAjuste WHERE LTRIM(RTRIM(ajue_num)) = LTRIM(RTRIM(@ajue_num))');

            try {
                if (ajueHeader.rowguid) {
                    await transaction.request()
                        .input('sUsuario_Id', sql.Char(6), padProfit(auditUser, 6))
                        .input('sCo_Sucu', sql.Char(6), padProfit(sucuCode || ajueHeader.co_sucu_in || '01', 6))
                        .input('sTablaOri', sql.VarChar(30), 'saAjuste')
                        .input('rowguidOri', sql.UniqueIdentifier, ajueHeader.rowguid)
                        .input('sTipo_Op', sql.Char(1), 'E')
                        .input('sMaquina', sql.VarChar(60), 'SYNC2K')
                        .input('sCampos', sql.VarChar(250), padProfit(ajue_num, 20))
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
                }
            } catch (pistaErr) {
                console.warn('[AJUSTES DELETE] Pista no insertada (no crítico):', pistaErr.message);
            }

            await transaction.commit();
            console.log(`🗑️ [AJUSTES DELETE SUCCESS] Ajuste ${ajue_num} eliminado permanentemente por ${auditUser}.`);
            return res.status(200).json({
                success: true,
                message: `Ajuste ${String(ajue_num).trim()} eliminado permanentemente.`
            });
        } catch (err) {
            console.error('❌ [AJUSTES DELETE ERROR REAL]:', err);
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }
    } catch (error) {
        console.error('❌ [AJUSTES DELETE CRITICAL]:', error.message || error);
        return res.status(500).json({
            success: false,
            message: error.message || `Error al eliminar el ajuste de inventario ${ajue_num}.`,
            error: error.message
        });
    }
});

/**
 * PUT /api/v1/ajustes/:ajue_num
 * Edita los renglones y datos de un Ajuste de Inventario antes de anulación.
 */
router.put('/:ajue_num', async (req, res) => {
    const { ajue_num } = req.params;
    const data = req.body;

    if (!ajue_num) {
        return res.status(400).json({ success: false, message: 'El número de ajuste es requerido.' });
    }

    if (!data.renglones || !Array.isArray(data.renglones) || data.renglones.length === 0) {
        return res.status(400).json({ success: false, message: 'Debe incluir al menos un renglón de artículo.' });
    }

    try {
        const pool = await resolveAjustesPool(req);

        // 0. Verificar que el ajuste exista y no esté anulado
        const ajueCheck = await pool.request()
            .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
            .query('SELECT TOP 1 ajue_num, RTRIM(ISNULL(motivo, \'\')) AS motivo, RTRIM(co_mone) AS co_mone, tasa, anulado FROM saAjuste WHERE LTRIM(RTRIM(ajue_num)) = LTRIM(RTRIM(@ajue_num))');

        if (!ajueCheck.recordset || ajueCheck.recordset.length === 0) {
            return res.status(404).json({ success: false, message: `El ajuste ${ajue_num} no fue encontrado.` });
        }

        const existingHeader = ajueCheck.recordset[0];
        if (existingHeader.anulado) {
            return res.status(400).json({ success: false, message: `El ajuste ${ajue_num} está anulado y no se puede editar.` });
        }

        // 1. Validar existencia de los nuevos artículos en saArticulo
        const artNamesMap = new Map();
        for (const reng of data.renglones) {
            const coArtTrim = String(reng.co_art || '').trim();
            if (!coArtTrim) continue;

            const artCheckRes = await pool.request()
                .input('co_art_val', sql.Char(30), padProfit(coArtTrim, 30))
                .query('SELECT TOP 1 co_art, RTRIM(art_des) as art_des FROM saArticulo WHERE LTRIM(RTRIM(co_art)) = LTRIM(RTRIM(@co_art_val))');

            if (!artCheckRes.recordset || artCheckRes.recordset.length === 0) {
                const artName = reng.art_des ? ` (${String(reng.art_des).trim()})` : '';
                return res.status(400).json({
                    success: false,
                    message: `El artículo "${coArtTrim}"${artName} no existe en el catálogo de inventario de esta sede.`
                });
            }
            artNamesMap.set(coArtTrim.toUpperCase(), artCheckRes.recordset[0].art_des);
        }

        // 2. Obtener renglones anteriores con su tipo_trans real
        const oldRengRes = await pool.request()
            .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
            .query(`
                SELECT r.co_tipo, r.co_art, r.co_alma, r.total_art,
                       RTRIM(ISNULL(t.tipo_trans, CASE WHEN RTRIM(r.co_tipo) = '02' THEN '1' ELSE '0' END)) AS tipo_trans
                FROM saAjusteReng r
                LEFT JOIN saTipoAjuste t ON r.co_tipo = t.co_tipo
                WHERE LTRIM(RTRIM(r.ajue_num)) = LTRIM(RTRIM(@ajue_num))
            `);

        const oldRenglones = oldRengRes.recordset || [];

        const [{ map: tiposMap }, { sucuCode, auditUser }, { coMone, tasaDia }] = await Promise.all([
            loadTiposAjusteMap(pool),
            resolveAuditBranchAndUser(pool, data, req, true),
            resolveCurrencyAndRate(pool, data, existingHeader)
        ]);

        const defaultIsSalida = String(data.tipo || '').toUpperCase() === 'SAL' || String(data.co_tipo || '').trim() === '02';
        const defaultCoTipo = defaultIsSalida ? '02' : '01';

        const preparedLines = [];
        for (const reng of data.renglones) {
            const qty = Math.abs(Number(reng.total_art || 0));
            if (qty <= 0) continue;
            const coArtClean = String(reng.co_art || '').trim();
            const coAlmaClean = String(reng.co_alma || '01').trim();
            const resolvedUni = await resolveAndEnsureArtUnidad(pool, coArtClean, reng.co_uni, auditUser, sucuCode);
            const { coTipo, isSalida } = resolveLineTipo(reng, defaultCoTipo, defaultIsSalida, tiposMap);
            preparedLines.push({
                coArtClean,
                coAlmaClean,
                artDes: reng.art_des || artNamesMap.get(coArtClean.toUpperCase()) || coArtClean,
                coUni: resolvedUni || 'UND',
                coTipo,
                isSalida,
                qty,
                costUnit: Math.max(0, Number(reng.cost_unit || 0))
            });
        }

        if (preparedLines.length === 0) {
            return res.status(400).json({ success: false, message: 'Debe incluir al menos un renglón con cantidad mayor a cero.' });
        }

        const transaction = new sql.Transaction(pool);
        await transaction.begin();

        try {
            // Revertir el stock de los renglones viejos primero
            for (const oldReng of oldRenglones) {
                const isOldSalida = String(oldReng.tipo_trans || '').trim() === '1';
                const qty = Math.abs(Number(oldReng.total_art || 0));
                const revertFactor = isOldSalida ? qty : -qty;

                await transaction.request()
                    .input('co_art_stk', sql.Char(30), padProfit(oldReng.co_art, 30))
                    .input('co_alma_stk', sql.Char(6), padProfit(oldReng.co_alma, 6))
                    .input('qty_stk', sql.Decimal(18, 5), revertFactor)
                    .query(`
                        UPDATE saStockAlmacen
                        SET stock = stock + @qty_stk
                        WHERE co_art = @co_art_stk AND co_alma = @co_alma_stk AND LTRIM(RTRIM(tipo)) = 'ACT';
                    `);
            }

            // Validar disponibilidad real luego de revertir los renglones anteriores
            await validateSalidaStockInTransaction(transaction, preparedLines, Boolean(data.allow_negative_stock));

            // Eliminar renglones anteriores
            await transaction.request()
                .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
                .query('DELETE FROM saAjusteReng WHERE LTRIM(RTRIM(ajue_num)) = LTRIM(RTRIM(@ajue_num))');

            let rengNum = 1;
            let hasEnt = false;
            let hasSal = false;
            for (const line of preparedLines) {
                if (line.isSalida) hasSal = true;
                else hasEnt = true;

                const coArt = padProfit(line.coArtClean, 30);
                const coAlma = padProfit(line.coAlmaClean, 6);
                const coUni = padProfit(line.coUni, 6);

                const rengGuidRes = await transaction.request().query('SELECT NEWID() AS guid');
                const rengGuid = rengGuidRes.recordset[0].guid;

                await transaction.request()
                    .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
                    .input('reng_num', sql.Int, rengNum)
                    .input('co_tipo', sql.Char(6), padProfit(line.coTipo, 6))
                    .input('co_art', sql.Char(30), coArt)
                    .input('co_alma', sql.Char(6), coAlma)
                    .input('co_uni', sql.Char(6), coUni)
                    .input('sco_uni', sql.Char(6), null)
                    .input('total_art', sql.Decimal(18, 5), line.qty)
                    .input('stotal_art', sql.Decimal(18, 5), 0)
                    .input('cost_unit', sql.Decimal(18, 5), line.costUnit)
                    .input('lote_asignado', sql.Bit, 0)
                    .input('costo_adi1', sql.Decimal(18, 5), 0)
                    .input('costo_adi2', sql.Decimal(18, 5), 0)
                    .input('costo_adi3', sql.Decimal(18, 5), 0)
                    .input('co_us_in', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_in', sql.Char(6), padProfit(sucuCode, 6))
                    .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                    .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                    .input('rowguid', sql.UniqueIdentifier, rengGuid)
                    .query(`
                        INSERT INTO saAjusteReng (
                            ajue_num, reng_num, co_tipo, co_art, co_alma, co_uni, sco_uni,
                            total_art, stotal_art, cost_unit, lote_asignado,
                            costo_adi1, costo_adi2, costo_adi3,
                            co_us_in, co_sucu_in, fe_us_in, co_us_mo, co_sucu_mo, fe_us_mo, rowguid
                        ) VALUES (
                            @ajue_num, @reng_num, @co_tipo, @co_art, @co_alma, @co_uni, @sco_uni,
                            @total_art, @stotal_art, @cost_unit, @lote_asignado,
                            @costo_adi1, @costo_adi2, @costo_adi3,
                            @co_us_in, @co_sucu_in, GETDATE(), @co_us_mo, @co_sucu_mo, GETDATE(), @rowguid
                        )
                    `);

                const newStockFactor = line.isSalida ? -line.qty : line.qty;
                await transaction.request()
                    .input('co_art_stk', sql.Char(30), coArt)
                    .input('co_alma_stk', sql.Char(6), coAlma)
                    .input('qty_stk', sql.Decimal(18, 5), newStockFactor)
                    .query(`
                        UPDATE saStockAlmacen
                        SET stock = stock + @qty_stk
                        WHERE co_art = @co_art_stk AND co_alma = @co_alma_stk AND LTRIM(RTRIM(tipo)) = 'ACT';

                        IF @@ROWCOUNT = 0
                        BEGIN
                            INSERT INTO saStockAlmacen (co_art, co_alma, tipo, stock)
                            VALUES (@co_art_stk, @co_alma_stk, 'ACT', CASE WHEN @qty_stk < 0 THEN 0 ELSE @qty_stk END);
                        END
                    `);

                rengNum++;
            }

            const motivoText = (data.motivo || existingHeader.motivo || 'Ajuste de Inventario').substring(0, 80);
            await transaction.request()
                .input('ajue_num', sql.Char(20), padProfit(ajue_num, 20))
                .input('motivo', sql.VarChar(80), motivoText)
                .input('co_mone', sql.Char(6), padProfit(coMone, 6))
                .input('tasa', sql.Decimal(21, 8), tasaDia)
                .input('co_us_mo', sql.Char(6), padProfit(auditUser, 6))
                .input('co_sucu_mo', sql.Char(6), padProfit(sucuCode, 6))
                .query(`
                    UPDATE saAjuste
                    SET motivo = @motivo, co_mone = @co_mone, tasa = @tasa,
                        fe_us_mo = GETDATE(), co_us_mo = @co_us_mo, co_sucu_mo = @co_sucu_mo
                    WHERE LTRIM(RTRIM(ajue_num)) = LTRIM(RTRIM(@ajue_num))
                `);

            await transaction.commit();
            const tipoResumen = hasEnt && hasSal ? 'MIX' : hasSal ? 'SAL' : 'ENT';
            console.log(`✅ [AJUSTES EDIT SUCCESS] Ajuste ${ajue_num} (${tipoResumen}) modificado exitosamente.`);
            return res.status(200).json({
                success: true,
                message: `Ajuste ${ajue_num} modificado con éxito.`,
                ajue_num: String(ajue_num).trim(),
                tipo: tipoResumen
            });

        } catch (err) {
            console.error('❌ [AJUSTES EDIT ERROR REAL]:', err);
            try { await transaction.rollback(); } catch (rbErr) {}
            throw err;
        }
    } catch (error) {
        console.error('❌ [AJUSTES EDIT CRITICAL]:', error.message || error);
        return res.status(500).json({
            success: false,
            message: error.message || `Error al modificar el ajuste de inventario ${ajue_num}.`,
            error: error.message
        });
    }
});

module.exports = router;
