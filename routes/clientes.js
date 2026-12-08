const express = require('express');
const router = express.Router();
const { sql, getPool, getServers } = require('../db');
const { executeWrite, writeResponse, paginatedResponse, padProfit, aggregateRead, resolveServer } = require('../helpers/multiSede');

function normalizeTaxId(raw) {
    return String(raw || '').trim().toUpperCase().replace(/[\s.-]/g, '');
}

function isPersonaNaturalCliente(cli) {
    if (!cli) return false;
    const cleanRif = normalizeTaxId(cli.rif);
    if (/^[JGC]\d{5,12}$/.test(cleanRif)) return false;
    if (/^[VEP]\d{5,12}$/.test(cleanRif)) return true;
    if (/^\d{5,12}$/.test(cleanRif)) return true;

    const cleanCoCli = normalizeTaxId(cli.co_cli);
    if (/^[JGC]\d{5,12}$/.test(cleanCoCli)) return false;
    if (/^[VEP]\d{5,12}$/.test(cleanCoCli)) return true;

    const tp = String(cli.tipo_per || '').trim();
    if (tp === '1' || tp === '2') return true;
    if (tp === '3' || tp === '4' || tp === '6') return false;

    if (/^\d{6,12}$/.test(cleanCoCli)) return true;
    return false;
}

function inferTipoPerFromRif(rif, currentTipoPer = '1') {
    const cleanRif = normalizeTaxId(rif);
    const current = String(currentTipoPer || '1').trim() || '1';
    if (/^[JGC]\d{5,12}$/.test(cleanRif)) {
        return (current === '4' || current === '5' || current === '6') ? current : '3';
    }
    if (/^[VEP]\d{5,12}$/.test(cleanRif) || /^\d{5,12}$/.test(cleanRif)) {
        return current === '2' ? '2' : '1';
    }
    return current;
}

function inferTipCliFromTaxId(codeOrRif) {
    const clean = normalizeTaxId(codeOrRif);
    if (!clean) return null;
    const first = clean.charAt(0);
    if (first === 'V' || first === 'E' || first === 'P' || /^\d+$/.test(clean)) return '01';
    if (first === 'J') return '02';
    if (first === 'C') return '03';
    if (first === 'G') return '04';
    return null;
}

function normalizeClienteRetentionFields(data, fallbackRow = null) {
    const effectiveRif = data.rif ?? fallbackRow?.rif ?? '';
    const effectiveCoCli = data.co_cli ?? fallbackRow?.co_cli ?? '';
    const requestedTipoPer = String(data.tipo_per || fallbackRow?.tipo_per || '1').trim() || '1';
    const effectiveTipoPer = inferTipoPerFromRif(effectiveRif || effectiveCoCli, requestedTipoPer);
    const isPersonaNatural = isPersonaNaturalCliente({
        rif: effectiveRif,
        co_cli: effectiveCoCli,
        tipo_per: effectiveTipoPer
    });

    const rawPorcEsp = data.porc_esp !== undefined
        ? (Number(data.porc_esp) || 0)
        : (Number(fallbackRow?.porc_esp) || 0);
    const rawContribuE = data.contribu_e !== undefined
        ? (data.contribu_e === true || data.contribu_e === 'true' || data.contribu_e === 1 || data.contribu_e === '1')
        : Boolean(fallbackRow?.contribu_e);

    const canBeEspecial = !isPersonaNatural && rawContribuE && rawPorcEsp > 0;
    return {
        tipo_per: effectiveTipoPer,
        isPersonaNatural,
        contribu_e: canBeEspecial ? 1 : 0,
        porc_esp: canBeEspecial ? rawPorcEsp : 0
    };
}

function sanitizeClienteRowForRead(c) {
    const norm = normalizeClienteRetentionFields(c);
    return {
        ...c,
        tipo_per: norm.tipo_per,
        contribu_e: Boolean(norm.contribu_e),
        porc_esp: norm.porc_esp,
        es_persona_natural: norm.isPersonaNatural
    };
}

// ── Helper: inputs del STORED PROCEDURE pInsertarCliente ───────────────────
function bindClienteInsert(r, data, defaults, ts = new Date(), auditUser = '999') {
    const d = defaults;
    r.input('sCo_Cli', sql.Char(16), padProfit(data.co_cli, 16));
    r.input('sLogin', sql.Char(20), '');
    r.input('sPassword', sql.Char(20), '');
    r.input('sSalesTax', sql.Char(8), null);
    r.input('sCli_Des', sql.VarChar(60), String(data.cli_des || data.descripcion || 'CLIENTE').trim().substring(0, 60));
    r.input('sCo_Seg', sql.Char(6), padProfit(data.co_seg || d.co_seg || '01', 6));
    r.input('sCo_Zon', sql.Char(6), padProfit(data.co_zon || d.co_zon, 6));
    r.input('sCo_Ven', sql.VarChar(10), data.co_ven || d.co_ven || '01');
    r.input('sEstado', sql.Char(1), '1');
    r.input('bInactivo', sql.Bit, data.inactivo ? 1 : 0);
    r.input('bValido', sql.Bit, 0);
    r.input('bSinCredito', sql.Bit, 0);
    r.input('bLunes', sql.Bit, 0);
    r.input('bMartes', sql.Bit, 0);
    r.input('bMiercoles', sql.Bit, 0);
    r.input('bJueves', sql.Bit, 0);
    r.input('bViernes', sql.Bit, 0);
    r.input('bSabado', sql.Bit, 0);
    r.input('bDomingo', sql.Bit, 0);
    r.input('sDirec1', sql.VarChar(sql.MAX), data.direc1 || '');
    r.input('sDirec2', sql.VarChar(sql.MAX), '');
    r.input('sDir_Ent2', sql.VarChar(sql.MAX), '');
    r.input('sHorar_Caja', sql.VarChar(sql.MAX), '');
    r.input('sFrecu_Vist', sql.VarChar(sql.MAX), '');
    r.input('sTelefonos', sql.VarChar(60), data.telefonos || '');
    r.input('sFax', sql.VarChar(60), '');
    r.input('sRespons', sql.VarChar(60), '');
    r.input('sdFecha_Reg', sql.SmallDateTime, ts);
    r.input('sTip_Cli', sql.Char(6), padProfit(data.tip_cli || d.tip_cli, 6));
    r.input('sSerialP', sql.Char(30), '');
    r.input('iPuntaje', sql.Int, 0);
    r.input('iId', sql.Int, 0);
    r.input('deMont_Cre', sql.Decimal(18, 5), 0);
    r.input('sCo_Mone', sql.Char(6), padProfit(data.co_mone || d.co_mone, 6));
    r.input('sCond_Pag', sql.Char(6), padProfit(data.cond_pag || data.co_cond || d.co_cond || '01', 6));
    r.input('iPlaz_pag', sql.Int, 0);
    r.input('deDesc_ppago', sql.Decimal(18, 5), 0);
    r.input('deDesc_Glob', sql.Decimal(18, 5), 0);
    r.input('sTipo_Iva', sql.Char(1), '1');
    r.input('deIva', sql.Decimal(18, 5), 0);
    r.input('sRif', sql.VarChar(18), data.rif || '');
    r.input('bContrib', sql.Bit, data.contribuyente === false ? 0 : 1);
    r.input('sDis_cen', sql.VarChar(sql.MAX), data.dis_cen || '<InformacionContable><Carpeta01><CuentaContable>1.1.05.001</CuentaContable></Carpeta01></InformacionContable>');
    r.input('sNit', sql.VarChar(18), '');
    r.input('sEmail', sql.VarChar(60), data.email || '');
    r.input('sCo_Cta_Ingr_Egr', sql.Char(20), padProfit(data.co_cta_ingr_egr || data.co_cta || d?.co_cta || '01', 20));
    r.input('sComentario', sql.VarChar(sql.MAX), data.comentario || 'Creado vía API');
    r.input('sCampo1', sql.VarChar(60), data.campo1 ? String(data.campo1).slice(0, 60) : '');
    r.input('sCampo2', sql.VarChar(60), data.campo2 ? String(data.campo2).slice(0, 60) : '');
    r.input('sCampo3', sql.VarChar(60), data.campo3 ? String(data.campo3).slice(0, 60) : '');
    r.input('sCampo4', sql.VarChar(60), data.campo4 ? String(data.campo4).slice(0, 60) : '');
    r.input('sCampo5', sql.VarChar(60), data.campo5 ? String(data.campo5).slice(0, 60) : '');
    r.input('sCampo6', sql.VarChar(60), data.campo6 ? String(data.campo6).slice(0, 60) : '');
    r.input('sCampo7', sql.VarChar(60), data.campo7 ? String(data.campo7).slice(0, 60) : '');
    r.input('sCampo8', sql.VarChar(60), data.campo8 ? String(data.campo8).slice(0, 60) : '');
    r.input('sCo_Us_In', sql.VarChar(10), auditUser);
    r.input('sMaquina', sql.VarChar(60), 'SYNC2K');
    r.input('sRevisado', sql.Char(1), '0');
    r.input('sTrasnfe', sql.Char(1), '0');
    r.input('sCo_Sucu_In', sql.Char(6), padProfit(d.co_sucu || '01', 6));
    const taxNorm = normalizeClienteRetentionFields(data);
    r.input('bJuridico', sql.Bit, taxNorm.isPersonaNatural ? 0 : 1);
    r.input('iTipo_Adi', sql.Int, 1);
    r.input('sMatriz', sql.Char(16), null);
    r.input('sCo_Tab', sql.Char(6), null);
    r.input('sTipo_Per', sql.Char(1), taxNorm.tipo_per);
    r.input('sCo_pais', sql.Char(6), 'VE');
    r.input('sCiudad', sql.VarChar(50), '');
    r.input('sZip', sql.VarChar(20), '');
    r.input('sWebSite', sql.VarChar(200), '');
    r.input('bContribu_E', sql.Bit, taxNorm.contribu_e);
    r.input('bRete_Regis_Doc', sql.Bit, 0);
    r.input('dePorc_Esp', sql.Decimal(18, 5), taxNorm.porc_esp);
    r.input('sN_cr', sql.Char(6), null);
    r.input('sN_db', sql.Char(6), null);
    r.input('sTComp', sql.Char(6), null);
    r.input('sEmail_alterno', sql.VarChar(60), '');
}

// ── Helper: inputs del STORED PROCEDURE pActualizarCliente ──────────────────
function bindClienteUpdate(r, data, row, ts = new Date(), auditUser = '999', defaults = null) {
    r.input('sCo_Cli', sql.Char(16), data.co_cli || row.co_cli);
    r.input('sCo_CliOri', sql.Char(16), row.co_cli);
    r.input('sLogin', sql.Char(20), '');
    r.input('sPassword', sql.Char(20), '');
    r.input('sSalesTax', sql.Char(8), null);
    r.input('sCli_Des', sql.VarChar(60), data.cli_des || data.descripcion || row.cli_des);
    r.input('sCo_Seg', sql.Char(6), '01');
    r.input('sCo_Zon', sql.Char(6), data.co_zon || row.co_zon);
    r.input('sCo_Ven', sql.VarChar(10), data.co_ven || row.co_ven || '01');
    r.input('sEstado', sql.Char(1), '1');
    r.input('bInactivo', sql.Bit, 0);
    r.input('bValido', sql.Bit, 0);
    r.input('bSinCredito', sql.Bit, 0);
    r.input('bLunes', sql.Bit, 0);
    r.input('bMartes', sql.Bit, 0);
    r.input('bMiercoles', sql.Bit, 0);
    r.input('bJueves', sql.Bit, 0);
    r.input('bViernes', sql.Bit, 0);
    r.input('bSabado', sql.Bit, 0);
    r.input('bDomingo', sql.Bit, 0);
    r.input('sDirec1', sql.VarChar(sql.MAX), data.direc1 ?? row.direc1 ?? '');
    r.input('sDirec2', sql.VarChar(sql.MAX), '');
    r.input('sDir_Ent2', sql.VarChar(sql.MAX), '');
    r.input('sHorar_Caja', sql.VarChar(sql.MAX), '');
    r.input('sFrecu_Vist', sql.VarChar(sql.MAX), '');
    r.input('sTelefonos', sql.VarChar(60), data.telefonos ?? row.telefonos ?? '');
    r.input('sFax', sql.VarChar(60), '');
    r.input('sRespons', sql.VarChar(60), '');
    r.input('sdFecha_reg', sql.SmallDateTime, ts);
    r.input('sTip_Cli', sql.Char(6), data.tip_cli || row.tip_cli);
    r.input('sSerialP', sql.Char(30), null);
    r.input('iPuntaje', sql.Int, 0);
    r.input('iId', sql.Int, 0);
    r.input('deMont_cre', sql.Decimal(18, 5), 0);
    r.input('sCo_Mone', sql.Char(6), padProfit(data.co_mone || row.co_mone, 6));
    r.input('sCond_Pag', sql.Char(6), padProfit(data.cond_pag || data.co_cond || row.cond_pag || defaults?.co_cond || '01', 6));
    r.input('iPlaz_pag', sql.Int, 0);
    r.input('deDesc_ppago', sql.Decimal(18, 5), 0);
    r.input('deDesc_Glob', sql.Decimal(18, 5), 0);
    r.input('sRif', sql.VarChar(18), data.rif ?? row.rif ?? '');
    // bContrib: convertir el booleano correctamente (true→1, false→0)
    r.input('bContrib', sql.Bit, data.contribuyente === true || data.contribuyente === 'true' ? 1 : 0);
    const existingDisCen = row.dis_cen ? String(row.dis_cen).trim() : '';
    const finalDisCen = existingDisCen ? existingDisCen : '<InformacionContable><Carpeta01><CuentaContable>1.1.05.001</CuentaContable></Carpeta01></InformacionContable>';
    r.input('sDis_cen', sql.VarChar(sql.MAX), finalDisCen);
    r.input('sNit', sql.VarChar(18), '');
    r.input('sEmail', sql.VarChar(60), data.email || '');
    r.input('sCo_Cta_Ingr_Egr', sql.Char(20), padProfit(data.co_cta_ingr_egr || data.co_cta || row.co_cta_ingr_egr || '01', 20));
    r.input('sComentario', sql.VarChar(sql.MAX), data.comentario || 'Editado vía API');
    r.input('sCampo1', sql.VarChar(60), data.campo1 !== undefined ? String(data.campo1).slice(0, 60) : (row.campo1 || ''));
    r.input('sCampo2', sql.VarChar(60), data.campo2 !== undefined ? String(data.campo2).slice(0, 60) : (row.campo2 || ''));
    r.input('sCampo3', sql.VarChar(60), data.campo3 !== undefined ? String(data.campo3).slice(0, 60) : (row.campo3 || ''));
    r.input('sCampo4', sql.VarChar(60), data.campo4 !== undefined ? String(data.campo4).slice(0, 60) : (row.campo4 || ''));
    r.input('sCampo5', sql.VarChar(60), data.campo5 !== undefined ? String(data.campo5).slice(0, 60) : (row.campo5 || ''));
    r.input('sCampo6', sql.VarChar(60), data.campo6 !== undefined ? String(data.campo6).slice(0, 60) : (row.campo6 || ''));
    r.input('sCampo7', sql.VarChar(60), data.campo7 !== undefined ? String(data.campo7).slice(0, 60) : (row.campo7 || ''));
    r.input('sCampo8', sql.VarChar(60), data.campo8 !== undefined ? String(data.campo8).slice(0, 60) : (row.campo8 || ''));
    r.input('sCo_Us_Mo', sql.VarChar(10), auditUser);
    r.input('sCo_Sucu_Mo', sql.Char(6), padProfit(defaults?.co_sucu || '01', 6));
    r.input('sMaquina', sql.VarChar(60), 'SYNC2K');
    r.input('sCampos', sql.VarChar(sql.MAX), null);
    r.input('sRevisado', sql.Char(1), '0');
    r.input('sTrasnfe', sql.Char(1), '0');
    const taxNorm = normalizeClienteRetentionFields(data, row);
    r.input('bJuridico', sql.Bit, taxNorm.isPersonaNatural ? 0 : 1);
    r.input('iTipo_Adi', sql.Int, 1);
    r.input('sMatriz', sql.Char(16), null);
    r.input('sCo_Tab', sql.Char(6), null);
    r.input('sTipo_Per', sql.Char(1), taxNorm.tipo_per);
    r.input('sCo_pais', sql.VarChar(6), 'VE');
    r.input('sCiudad', sql.VarChar(50), '');
    r.input('sZip', sql.VarChar(20), '');
    r.input('sWebSite', sql.VarChar(200), '');
    r.input('bContribu_E', sql.Bit, taxNorm.contribu_e);
    r.input('bRete_Regis_Doc', sql.Bit, 0);
    r.input('dePorc_Esp', sql.Decimal(18, 5), taxNorm.porc_esp);
    r.input('tsValidador', sql.VarBinary(8), row.validador);
    r.input('gRowguid', sql.UniqueIdentifier, null);
    r.input('sN_cr', sql.Char(6), null);
    r.input('sN_db', sql.Char(6), null);
    r.input('sTComp', sql.Char(6), null);
    r.input('sEmail_alterno', sql.VarChar(60), '');
}

// ── Helper: carga defaults de FK ───────────────────────────────────────────
async function loadDefaults(pool, srv = null) {
    const defaultSucu = (srv?.profit_branch_codes || []).find(b => b.is_default)?.code
        || (srv?.profit_branch_codes || [])[0]?.code
        || (srv?.profit_branch_codes || [])[0]
        || null;

    const srvDefaults = srv?.sql_config?.profit_defaults || {};
    const isAldanet = Boolean(
        (process.env.LOCAL_BRANCH_NAME && process.env.LOCAL_BRANCH_NAME.toLowerCase().includes('aldanet')) ||
        (srv?.name && srv.name.toLowerCase().includes('aldanet')) ||
        (srv?.server && srv.server.toLowerCase().includes('aldanet')) ||
        (srv?.database && srv.database.toLowerCase().includes('aldanet'))
    );

    const prefCta = srvDefaults.default_cta_ingr_egr || srv?.default_cta_ingr_egr || (isAldanet ? 'I-001' : '01');
    const prefZon = srvDefaults.default_zone || srv?.default_zone || (isAldanet ? '004' : '01');
    const prefTip = srvDefaults.default_client_type || srv?.default_client_type || '01';
    const prefSeg = srvDefaults.default_segment || srv?.default_segment || '01';
    const prefVen = srvDefaults.default_seller || srv?.default_seller || '01';

    const [cta, seg, zon, ven, tip, mon, cond, sucu] = await Promise.all([
        pool.request()
            .input('prefCta', sql.VarChar(20), prefCta)
            .query("SELECT TOP 1 RTRIM(co_cta_ingr_egr) AS id FROM saCuentaIngEgr ORDER BY CASE WHEN RTRIM(co_cta_ingr_egr) = @prefCta THEN 0 WHEN RTRIM(co_cta_ingr_egr) = '01' THEN 1 ELSE 2 END, co_cta_ingr_egr"),
        pool.request()
            .input('prefSeg', sql.VarChar(6), prefSeg)
            .query("SELECT TOP 1 RTRIM(co_seg) AS id FROM saSegmento ORDER BY CASE WHEN RTRIM(co_seg) = @prefSeg THEN 0 ELSE 1 END, co_seg"),
        pool.request()
            .input('prefZon', sql.VarChar(6), prefZon)
            .query("SELECT TOP 1 RTRIM(co_zon) AS id FROM saZona ORDER BY CASE WHEN RTRIM(co_zon) = @prefZon THEN 0 WHEN RTRIM(co_zon) = '01' THEN 1 ELSE 2 END, co_zon"),
        pool.request()
            .input('prefVen', sql.VarChar(10), prefVen)
            .query("SELECT TOP 1 RTRIM(co_ven) AS id FROM saVendedor ORDER BY CASE WHEN RTRIM(co_ven) = @prefVen THEN 0 ELSE 1 END, co_ven"),
        pool.request()
            .input('prefTip', sql.VarChar(6), prefTip)
            .query("SELECT TOP 1 RTRIM(tip_cli) AS id FROM saTipoCliente ORDER BY CASE WHEN RTRIM(tip_cli) = @prefTip THEN 0 WHEN RTRIM(tip_cli) = '01' THEN 1 ELSE 2 END, tip_cli"),
        pool.request().query(`SELECT TOP 1 RTRIM(co_mone) AS id FROM saMoneda ORDER BY CASE WHEN RTRIM(co_mone) IN (${isAldanet ? "'USD','US$','BS'" : "'BS','VES','BSF'"}) THEN 0 ELSE 1 END, co_mone`),
        pool.request().query('SELECT TOP 1 RTRIM(co_cond) AS id FROM saCondicionPago'),
        pool.request().query("SELECT TOP 1 RTRIM(co_sucur) AS id FROM saSucursal ORDER BY CASE WHEN RTRIM(co_sucur) = '01' THEN 0 ELSE 1 END, co_sucur")
    ]);
    return {
        co_cta: cta.recordset[0]?.id || (isAldanet ? 'I-001' : '01'),
        co_seg: seg.recordset[0]?.id || prefSeg,
        co_zon: zon.recordset[0]?.id || prefZon,
        co_ven: ven.recordset[0]?.id || prefVen,
        tip_cli: tip.recordset[0]?.id || prefTip,
        co_mone: mon.recordset[0]?.id || '01',
        co_cond: cond.recordset[0]?.id || '01',
        co_sucu: defaultSucu || sucu.recordset[0]?.id || '01'
    };
}

/**
 * Resuelve un código de vendedor válido y ACTIVO en la base de datos de la sede.
 * Prioridad:
 * 1. Vendedor solicitado explícitamente en el payload (data.co_ven, ej: el configurado por la sede).
 * 2. Vendedor previo o default de la base de datos (defaults.co_ven).
 * 3. Vendedor '01' si existe y está activo.
 * 4. El primer vendedor activo encontrado en saVendedor.
 * 5. auditUser si es válido.
 */
async function resolveActiveCoVen(pool, requestedVen, defaultVen, auditUser) {
    if (requestedVen && typeof requestedVen === 'string') {
        const clean = requestedVen.trim().toUpperCase();
        if (clean) {
            const check = await pool.request()
                .input('co_ven', sql.VarChar, clean)
                .query("SELECT RTRIM(co_ven) as co_ven FROM saVendedor WHERE RTRIM(co_ven) = @co_ven AND inactivo = 0");
            if (check.recordset.length > 0) {
                return check.recordset[0].co_ven;
            }
        }
    }

    if (defaultVen && typeof defaultVen === 'string') {
        const cleanDef = defaultVen.trim().toUpperCase();
        if (cleanDef) {
            const checkDef = await pool.request()
                .input('co_ven', sql.VarChar, cleanDef)
                .query("SELECT RTRIM(co_ven) as co_ven FROM saVendedor WHERE RTRIM(co_ven) = @co_ven AND inactivo = 0");
            if (checkDef.recordset.length > 0) {
                return checkDef.recordset[0].co_ven;
            }
        }
    }

    const check01 = await pool.request()
        .query("SELECT RTRIM(co_ven) as co_ven FROM saVendedor WHERE RTRIM(co_ven) = '01' AND inactivo = 0");
    if (check01.recordset.length > 0) {
        return check01.recordset[0].co_ven;
    }

    const checkAny = await pool.request()
        .query("SELECT TOP 1 RTRIM(co_ven) as co_ven FROM saVendedor WHERE inactivo = 0 ORDER BY co_ven ASC");
    if (checkAny.recordset.length > 0) {
        return checkAny.recordset[0].co_ven;
    }

    return (auditUser || '01').substring(0, 6);
}

/**
 * Valida y resuelve las llaves foráneas del cliente contra los catálogos reales de la sede
 * (ej. mapeo de alias de moneda US$ <-> USD) para evitar conflictos de FK en Profit Plus.
 */
async function resolveValidClientFks(pool, data, defaults, existingRow = null) {
    const [monRes, zonRes, tipRes, segRes, condRes, ctaRes] = await Promise.all([
        pool.request().query('SELECT RTRIM(co_mone) AS id FROM saMoneda'),
        pool.request().query('SELECT RTRIM(co_zon) AS id FROM saZona'),
        pool.request().query('SELECT RTRIM(tip_cli) AS id FROM saTipoCliente'),
        pool.request().query('SELECT RTRIM(co_seg) AS id FROM saSegmento'),
        pool.request().query('SELECT RTRIM(co_cond) AS id FROM saCondicionPago'),
        pool.request().query('SELECT RTRIM(co_cta_ingr_egr) AS id FROM saCuentaIngEgr')
    ]);

    const findMatch = (rows, val) => {
        if (!val) return null;
        const clean = String(val).trim().toUpperCase();
        const found = rows.find(r => String(r.id || '').trim().toUpperCase() === clean);
        return found ? String(found.id).trim() : null;
    };

    const monRows = monRes.recordset || [];
    let resolvedMone = findMatch(monRows, data.co_mone);
    if (!resolvedMone && data.co_mone) {
        const reqMone = String(data.co_mone).trim().toUpperCase();
        const usdAliases = ['US$', 'USD', 'DOL', '$', 'US'];
        const bsAliases = ['BS', 'VES', 'BSF', 'BSS'];
        if (usdAliases.includes(reqMone)) {
            for (const alias of usdAliases) {
                resolvedMone = findMatch(monRows, alias);
                if (resolvedMone) break;
            }
        } else if (bsAliases.includes(reqMone)) {
            for (const alias of bsAliases) {
                resolvedMone = findMatch(monRows, alias);
                if (resolvedMone) break;
            }
        }
    }
    const tipRows = tipRes.recordset || [];
    const reqTipCli = String(data.tip_cli || '').trim().toUpperCase();
    const explicitStandardTip = ['01', '02', '03', '04'].includes(reqTipCli) ? reqTipCli : null;
    const inferredTip = inferTipCliFromTaxId(data.co_cli || data.rif || existingRow?.co_cli || existingRow?.rif);

    data.co_mone = resolvedMone || findMatch(monRows, existingRow?.co_mone) || defaults.co_mone;
    data.co_zon = findMatch(zonRes.recordset || [], data.co_zon) || findMatch(zonRes.recordset || [], existingRow?.co_zon) || defaults.co_zon;
    data.tip_cli =
        findMatch(tipRows, explicitStandardTip) ||
        findMatch(tipRows, inferredTip) ||
        findMatch(tipRows, data.tip_cli) ||
        findMatch(tipRows, existingRow?.tip_cli) ||
        defaults.tip_cli;
    data.co_seg = findMatch(segRes.recordset || [], data.co_seg) || findMatch(segRes.recordset || [], existingRow?.co_seg) || defaults.co_seg;
    data.cond_pag = findMatch(condRes.recordset || [], data.cond_pag || data.co_cond) || findMatch(condRes.recordset || [], existingRow?.cond_pag) || defaults.co_cond;
    data.co_cta_ingr_egr = findMatch(ctaRes.recordset || [], data.co_cta_ingr_egr || data.co_cta) || findMatch(ctaRes.recordset || [], existingRow?.co_cta_ingr_egr) || defaults.co_cta;
}

/**
 * @swagger
 * tags:
 *   name: Clientes
 *   description: Gestión de clientes (Rif, Direcciones, etc.)
 */

// ────────────────────────────────────────────────────────────────────────────
// 1. GET /api/v1/clientes — Listado paginado desde todas las sedes
// ────────────────────────────────────────────────────────────────────────────
/**
 * @swagger
 * /api/v1/clientes:
 *   get:
 *     summary: Obtener listado paginado de clientes de todas las sedes
 *     tags: [Clientes]
 *     parameters:
 *       - in: query
 *         name: page
 *         schema: { type: integer, default: 1 }
 *       - in: query
 *         name: limit
 *         schema: { type: integer, default: 10 }
 *       - in: query
 *         name: co_ven
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Listado de clientes
 */
router.get('/', async (req, res) => {
    try {
        const page = parseInt(req.query.page) || 1;
        const limit = parseInt(req.query.limit) || 10;
        let servers = getServers();
        if (req.query.sede_id) servers = servers.filter(s => s.id === req.query.sede_id);
        else if (req.query.sede) servers = servers.filter(s => s.id === req.query.sede);

        const offset = (page - 1) * limit;
        let globalTotal = 0;

        const allData = await Promise.all(servers.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const co_ven = req.query.co_ven;
                const co_us_in = req.query.co_us_in || co_ven;

                let whereSQL = "WHERE cli.inactivo = 0 ";
                const request = pool.request();

                if (co_us_in) {
                    request.input('user_filter', sql.VarChar, co_us_in.trim().toUpperCase());
                    whereSQL += " AND (LTRIM(RTRIM(cli.co_us_in)) = @user_filter OR LTRIM(RTRIM(cli.co_ven)) = @user_filter) ";
                }

                // Fetch Total Count
                const countRes = await request.query(`SELECT COUNT(*) AS total FROM saCliente cli ${whereSQL}`);
                globalTotal += countRes.recordset[0].total;

                // Fetch Paginated Chunk
                request.input('offset', sql.Int, offset);
                request.input('limit', sql.Int, limit);

                const result = await request.query(
                    `SELECT RTRIM(cli.co_cli) AS co_cli, RTRIM(cli.cli_des) AS descripcion,
                            RTRIM(cli.rif) AS rif, RTRIM(cli.direc1) AS direc1,
                            RTRIM(cli.telefonos) AS telefonos, RTRIM(cli.email) AS email,
                            RTRIM(cli.co_zon) AS co_zon, RTRIM(z.zon_des) AS zon_des,
                            cli.contrib, RTRIM(cli.tipo_per) AS tipo_per, cli.contribu_e, cli.porc_esp,
                            RTRIM(cli.co_ven) AS co_ven, RTRIM(v.ven_des) AS ven_des,
                            RTRIM(cli.tip_cli) AS tip_cli
                     FROM saCliente cli
                     LEFT JOIN saVendedor v ON cli.co_ven = v.co_ven
                     LEFT JOIN saZona z ON cli.co_zon = z.co_zon
                     ${whereSQL} 
                     ORDER BY cli.cli_des
                     OFFSET @offset ROWS FETCH NEXT @limit ROWS ONLY`
                );
                return result.recordset.map(c => ({ ...sanitizeClienteRowForRead(c), sede_id: srv.id, sede_nombre: srv.name }));
            } catch (e) {
                console.error(`Error al listar clientes en sede ${srv.id}:`, e.message);
                return [];
            }
        }));

        const combined = [].concat(...allData);
        combined.sort((a, b) => a.descripcion.localeCompare(b.descripcion));

        // Si hay varios servidores, el combine superará el límite, lo re-recortamos a la página final.
        const items = combined.slice(0, limit);

        return res.json({
            success: true,
            page,
            limit,
            total_items: globalTotal,
            total_pages: Math.ceil(globalTotal / limit),
            data: items
        });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno al consultar clientes.', error: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// 2. GET /api/v1/clientes/search — Búsqueda con filtros
// ────────────────────────────────────────────────────────────────────────────
router.get('/search', async (req, res) => {
    try {
        const page = parseInt(req.query.page) || 1;
        const limit = parseInt(req.query.limit) || 30;

        const FIELD_MAP = {
            co_cli: 'co_cli', descripcion: 'cli_des', cli_des: 'cli_des', rif: 'rif',
            direccion: 'direc1', telefonos: 'telefonos', email: 'email',
            co_ven: 'co_ven', co_us_in: 'co_us_in'
        };

        const rawQueryTerm = String(req.query.q || req.query.search || '').trim();
        const rawFilters = Object.entries(req.query)
            .filter(([k, v]) => FIELD_MAP[k] && v)
            .map(([k, v]) => ({ param: k, column: FIELD_MAP[k], value: String(v).trim() }));

        if (!rawQueryTerm && !rawFilters.length)
            return res.status(400).json({ success: false, message: 'Especifique al menos un parámetro de búsqueda.' });

        const textFilters = rawFilters.filter(f => !['co_ven', 'co_us_in'].includes(f.param));
        const userFilters = rawFilters.filter(f => ['co_ven', 'co_us_in'].includes(f.param));

        // Si se pasa q/search o múltiples campos de identidad con el mismo valor (co_cli/descripcion/rif),
        // combinarlos con OR en lugar de AND para que coincida por código, nombre o RIF.
        const uniqueTextValues = [...new Set(textFilters.map(f => f.value.toLowerCase()))];
        const useOrForText = Boolean(rawQueryTerm) || (textFilters.length > 1 && uniqueTextValues.length === 1);

        const sqlInputs = [];
        let whereClause = 'WHERE cli.inactivo = 0 ';

        if (rawQueryTerm) {
            sqlInputs.push({ param: 'q_search', value: rawQueryTerm });
            whereClause += `AND (cli.co_cli LIKE '%' + @q_search + '%' OR cli.cli_des LIKE '%' + @q_search + '%' OR cli.rif LIKE '%' + @q_search + '%') `;
        } else if (useOrForText) {
            const orParts = textFilters.map(f => {
                sqlInputs.push({ param: f.param, value: f.value });
                return `cli.${f.column} LIKE '%' + @${f.param} + '%'`;
            });
            whereClause += `AND (${orParts.join(' OR ')}) `;
        } else {
            textFilters.forEach(f => {
                sqlInputs.push({ param: f.param, value: f.value });
                whereClause += `AND cli.${f.column} LIKE '%' + @${f.param} + '%' `;
            });
        }

        userFilters.forEach(f => {
            sqlInputs.push({ param: f.param, value: f.value });
            whereClause += `AND (LTRIM(RTRIM(cli.co_us_in)) = @${f.param} OR LTRIM(RTRIM(cli.co_ven)) = @${f.param}) `;
        });

        let servers = getServers();
        if (req.query.sede_id) servers = servers.filter(s => s.id === req.query.sede_id);
        else if (req.query.sede) servers = servers.filter(s => s.id === req.query.sede);

        const offset = (page - 1) * limit;
        let globalTotal = 0;

        const allData = await Promise.all(servers.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);

                // Fetch Total Count
                const countReq = pool.request();
                sqlInputs.forEach(f => countReq.input(f.param, sql.VarChar, f.value));
                const countRes = await countReq.query(`SELECT COUNT(*) AS total FROM saCliente cli LEFT JOIN saVendedor v ON cli.co_ven = v.co_ven LEFT JOIN saZona z ON cli.co_zon = z.co_zon ${whereClause}`);
                globalTotal += countRes.recordset[0].total;

                // Fetch Paginated Chunk
                const r = pool.request();
                sqlInputs.forEach(f => r.input(f.param, sql.VarChar, f.value));
                r.input('offset', sql.Int, offset);
                r.input('limit', sql.Int, limit);

                const result = await r.query(
                    `SELECT RTRIM(cli.co_cli) AS co_cli, RTRIM(cli.cli_des) AS descripcion,
                            RTRIM(cli.rif) AS rif, RTRIM(cli.direc1) AS direc1,
                            RTRIM(cli.telefonos) AS telefonos, RTRIM(cli.email) AS email,
                            RTRIM(cli.co_zon) AS co_zon, RTRIM(z.zon_des) AS zon_des,
                            cli.contrib, RTRIM(cli.tipo_per) AS tipo_per, cli.contribu_e, cli.porc_esp,
                            RTRIM(cli.co_ven) AS co_ven, RTRIM(v.ven_des) AS ven_des,
                            RTRIM(cli.tip_cli) AS tip_cli
                     FROM saCliente cli
                     LEFT JOIN saVendedor v ON cli.co_ven = v.co_ven
                     LEFT JOIN saZona z ON cli.co_zon = z.co_zon
                     ${whereClause} 
                     ORDER BY cli.cli_des
                     OFFSET @offset ROWS FETCH NEXT @limit ROWS ONLY`
                );
                return result.recordset.map(c => ({ ...sanitizeClienteRowForRead(c), sede_id: srv.id, sede_nombre: srv.name }));
            } catch (e) { return []; }
        }));

        const combined = [].concat(...allData);
        combined.sort((a, b) => a.descripcion.localeCompare(b.descripcion));

        const items = combined.slice(0, limit);

        return res.json({
            success: true,
            page,
            limit,
            total_items: globalTotal,
            total_pages: Math.ceil(globalTotal / limit),
            data: items
        });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error en búsqueda.', error: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// 2.1 GET /api/v1/clientes/export-all — Exportar todos los clientes de la sede
// ────────────────────────────────────────────────────────────────────────────
router.get('/export-all', async (req, res) => {
    try {
        const srv = resolveServer(req);
        if (!srv) return res.status(404).json({ success: false, message: 'No hay sede disponible.' });

        const pool = await getPool(srv.id, req.sqlAuth);
        const result = await pool.request().query(
            `SELECT RTRIM(co_cli) AS co_cli, RTRIM(cli_des) AS cli_des, RTRIM(rif) AS rif,
                    RTRIM(direc1) AS direc1, RTRIM(telefonos) AS telefonos, RTRIM(email) AS email,
                    RTRIM(co_zon) AS co_zon, RTRIM(co_seg) AS co_seg, RTRIM(co_ven) AS co_ven,
                    RTRIM(tip_cli) AS tip_cli, RTRIM(co_mone) AS co_mone, RTRIM(cond_pag) AS cond_pag,
                    RTRIM(co_cta_ingr_egr) AS co_cta_ingr_egr, contrib, contribu_e, porc_esp,
                    RTRIM(tipo_per) AS tipo_per, inactivo
             FROM saCliente`
        );

        return res.status(200).json({
            success: true,
            sede_id: srv.id,
            sede_nombre: srv.name,
            count: result.recordset.length,
            data: result.recordset
        });
    } catch (error) {
        console.error('[CLIENTES EXPORT ERROR]:', error);
        res.status(500).json({ success: false, message: 'Error exportando clientes', error: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// 2.2 POST /api/v1/clientes/import-batch — Importar lote de clientes faltantes
// ────────────────────────────────────────────────────────────────────────────
router.post('/import-batch', async (req, res) => {
    try {
        const { items } = req.body;
        if (!Array.isArray(items) || items.length === 0) {
            return res.status(200).json({ success: true, migrated: 0, errors: [] });
        }

        const srv = resolveServer(req);
        if (!srv) return res.status(404).json({ success: false, message: 'No hay sede disponible.' });

        const pool = await getPool(srv.id, req.sqlAuth);
        const defaults = await loadDefaults(pool, srv);
        const auditUser = (req.profitUser || req.sqlAuth?.user || '01').substring(0, 10).toUpperCase();

        let migratedCount = 0;
        const errors = [];

        const [existingRes, segRes, zonRes, venRes, tipRes, condRes, monRes] = await Promise.all([
            pool.request().query('SELECT RTRIM(co_cli) AS co_cli FROM saCliente'),
            pool.request().query('SELECT RTRIM(co_seg) AS id FROM saSegmento'),
            pool.request().query('SELECT RTRIM(co_zon) AS id FROM saZona'),
            pool.request().query('SELECT RTRIM(co_ven) AS id FROM saVendedor'),
            pool.request().query('SELECT RTRIM(tip_cli) AS id FROM saTipoCliente'),
            pool.request().query('SELECT RTRIM(co_cond) AS id FROM saCondicionPago'),
            pool.request().query('SELECT RTRIM(co_mone) AS id FROM saMoneda')
        ]);

        const existingSet = new Set(existingRes.recordset.map(r => (r.co_cli || '').trim().toUpperCase()));
        const segSet = new Set(segRes.recordset.map(r => (r.id || '').trim().toUpperCase()));
        const zonSet = new Set(zonRes.recordset.map(r => (r.id || '').trim().toUpperCase()));
        const venSet = new Set(venRes.recordset.map(r => (r.id || '').trim().toUpperCase()));
        const tipSet = new Set(tipRes.recordset.map(r => (r.id || '').trim().toUpperCase()));
        const condSet = new Set(condRes.recordset.map(r => (r.id || '').trim().toUpperCase()));
        const monSet = new Set(monRes.recordset.map(r => (r.id || '').trim().toUpperCase()));

        for (const item of items) {
            const co_cli = (item.co_cli || '').trim().toUpperCase();
            if (!co_cli || existingSet.has(co_cli)) continue;

            try {
                const dataToInsert = { ...item };

                dataToInsert.co_seg = segSet.has((dataToInsert.co_seg || '').trim().toUpperCase()) ? dataToInsert.co_seg : defaults.co_seg;
                dataToInsert.co_zon = zonSet.has((dataToInsert.co_zon || '').trim().toUpperCase()) ? dataToInsert.co_zon : defaults.co_zon;
                dataToInsert.co_ven = venSet.has((dataToInsert.co_ven || '').trim().toUpperCase()) ? dataToInsert.co_ven : defaults.co_ven;
                dataToInsert.tip_cli = tipSet.has((dataToInsert.tip_cli || '').trim().toUpperCase()) ? dataToInsert.tip_cli : defaults.tip_cli;
                dataToInsert.cond_pag = condSet.has((dataToInsert.cond_pag || '').trim().toUpperCase()) ? dataToInsert.cond_pag : (defaults.co_cond || '01');
                dataToInsert.co_mone = monSet.has((dataToInsert.co_mone || '').trim().toUpperCase()) ? dataToInsert.co_mone : defaults.co_mone;
                dataToInsert.co_cta_ingr_egr = dataToInsert.co_cta_ingr_egr || defaults.co_cta || '01';

                const r = new sql.Request(pool);
                bindClienteInsert(r, dataToInsert, defaults, new Date(), auditUser);
                await r.execute('pInsertarCliente');

                if (item.cli_des && item.cli_des.length > 60) {
                    try {
                        await pool.request()
                            .input('cli', sql.Char(16), padProfit(co_cli, 16))
                            .input('des', sql.VarChar(120), String(item.cli_des).trim().substring(0, 120))
                            .query('UPDATE saCliente SET cli_des = @des WHERE LTRIM(RTRIM(co_cli)) = LTRIM(RTRIM(@cli))');
                    } catch { }
                }

                if (dataToInsert.inactivo) {
                    await pool.request()
                        .input('cli', sql.Char(16), padProfit(co_cli, 16))
                        .query('UPDATE saCliente SET inactivo = 1 WHERE LTRIM(RTRIM(co_cli)) = LTRIM(RTRIM(@cli))');
                }

                existingSet.add(co_cli);
                migratedCount++;
            } catch (err) {
                errors.push(`Cliente ${co_cli} (${item.cli_des || item.descripcion}): ${err.message}`);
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
        console.error('[CLIENTES IMPORT BATCH ERROR]:', error);
        res.status(500).json({ success: false, message: 'Error importando lote de clientes', error: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// 3. GET /api/v1/clientes/:co_cli — Detalle del cliente desde todas las sedes
// ────────────────────────────────────────────────────────────────────────────
/**
 * @swagger
 * /api/v1/clientes/{co_cli}:
 *   get:
 *     summary: Obtener detalle de un cliente específico por su código
 *     tags: [Clientes]
 *     parameters:
 *       - in: path
 *         name: co_cli
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Detalle del cliente
 *       404:
 *         description: Cliente no encontrado
 */
router.get('/:co_cli', async (req, res) => {
    try {
        const { co_cli } = req.params;
        const servers = getServers();

        const results = await Promise.all(servers.map(async (srv) => {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const result = await pool.request().input('co_cli', sql.VarChar, co_cli).query(
                    `SELECT RTRIM(cli.co_cli) AS co_cli, RTRIM(cli.cli_des) AS descripcion,
                            RTRIM(cli.rif) AS rif, RTRIM(cli.direc1) AS direc1,
                            RTRIM(cli.telefonos) AS telefonos, RTRIM(cli.email) AS email,
                            RTRIM(cli.co_ven) AS co_ven, RTRIM(v.ven_des) AS ven_des,
                            RTRIM(cli.co_zon) AS co_zon, RTRIM(z.zon_des) AS zon_des,
                            RTRIM(cli.co_seg) AS co_seg, cli.inactivo, cli.contrib,
                            RTRIM(cli.tipo_per) AS tipo_per, cli.contribu_e, cli.porc_esp,
                            RTRIM(cli.tip_cli) AS tip_cli
                     FROM saCliente cli
                     LEFT JOIN saVendedor v ON cli.co_ven = v.co_ven
                     LEFT JOIN saZona z ON cli.co_zon = z.co_zon
                     WHERE LTRIM(RTRIM(cli.co_cli)) = LTRIM(RTRIM(@co_cli))`
                );
                if (!result.recordset.length) return null;
                return { ...sanitizeClienteRowForRead(result.recordset[0]), sede_id: srv.id, sede_nombre: srv.name };
            } catch (e) { return { sede_id: srv.id, sede_nombre: srv.name, error: e.message }; }
        }));

        const found = results.filter(r => r && !r.error);
        if (!found.length)
            return res.status(404).json({ success: false, message: 'Cliente no encontrado en ninguna sede.' });

        res.status(200).json({ success: true, count: found.length, data: results.filter(r => r !== null) });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// 4. POST /api/v1/clientes — Crear cliente (targeted o broadcast)
// ────────────────────────────────────────────────────────────────────────────
router.post('/', async (req, res) => {
    try {
        const data = req.body;
        if (!data.co_cli || (!data.cli_des && !data.descripcion))
            return res.status(400).json({ success: false, message: 'Campos obligatorios: co_cli, descripcion' });

        const outcome = await executeWrite(req.query.sede || null, req.sqlAuth, async (pool, srv) => {
            const co_cli = (data.co_cli || data.rif || '').trim().toUpperCase();
            const check = await pool.request().input('co_cli', sql.VarChar, co_cli).query(
                'SELECT 1 FROM saCliente WHERE LTRIM(RTRIM(co_cli)) = LTRIM(RTRIM(@co_cli))'
            );
            if (check.recordset.length > 0) {
                return { skipped: true, message: 'Cliente ya registrado en esta sede' };
            }

            const defaults = await loadDefaults(pool, srv);
            const r = new sql.Request(pool);
            let auditUser = (req.profitUser || req.sqlAuth?.user || '01').substring(0, 10).toUpperCase();

            const payload = { ...data };

            // Resolver vendedor activo: prioridad al configurado por sede, fallback a default/'01'
            payload.co_ven = await resolveActiveCoVen(pool, payload.co_ven, defaults.co_ven, auditUser);
            await resolveValidClientFks(pool, payload, defaults);

            bindClienteInsert(r, payload, defaults, new Date(), auditUser);
            await r.execute('pInsertarCliente');
        });

        return writeResponse(res, outcome, `Sede "${req.query.sede}" no encontrada.`);
    } catch (error) {
        console.error('[CLIENTES POST FATAL ERROR]:', error);
        res.status(500).json({
            success: false,
            message: 'Error al procesar la creación del cliente.',
            error: error.message || String(error)
        });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// 5. PUT /api/v1/clientes/:co_cli — Actualizar cliente (targeted o broadcast)
// ────────────────────────────────────────────────────────────────────────────
router.put('/:co_cli', async (req, res) => {
    try {
        const { co_cli } = req.params;
        const data = req.body;

        const outcome = await executeWrite(req.query.sede || null, req.sqlAuth, async (pool, srv) => {
            const check = await pool.request().input('co_cli', sql.VarChar, co_cli).query(
                `SELECT validador,
                        RTRIM(co_cli)           AS co_cli,
                        RTRIM(cli_des)          AS cli_des, 
                        RTRIM(co_seg)           AS co_seg,
                        RTRIM(co_zon)           AS co_zon,
                        RTRIM(co_ven)           AS co_ven,
                        RTRIM(tip_cli)          AS tip_cli,
                        RTRIM(co_mone)          AS co_mone,
                        RTRIM(cond_pag)         AS cond_pag,
                        RTRIM(co_cta_ingr_egr)  AS co_cta_ingr_egr,
                        RTRIM(tipo_per)         AS tipo_per,
                        RTRIM(direc1)           AS direc1,
                        RTRIM(telefonos)        AS telefonos,
                        RTRIM(rif)              AS rif,
                        contrib,
                        contribu_e,
                        CAST(dis_cen AS VARCHAR(MAX)) AS dis_cen
                 FROM saCliente WHERE LTRIM(RTRIM(co_cli)) = LTRIM(RTRIM(@co_cli))`
            );
            if (!check.recordset.length) throw new Error('El cliente no existe en esta sede.');

            const row = check.recordset[0];

            // Siempre cargar defaults reales de FK para garantizar valores válidos
            const defaults = await loadDefaults(pool, srv);
            row.co_mone = row.co_mone || defaults.co_mone;
            row.tip_cli = row.tip_cli || defaults.tip_cli;
            row.co_zon = row.co_zon || defaults.co_zon;
            row.co_ven = row.co_ven || defaults.co_ven;

            const r = new sql.Request(pool);
            const auditUser = (req.profitUser || req.sqlAuth?.user || '01').substring(0, 10).toUpperCase();

            const payload = { ...data };

            // Resolver vendedor activo: prioridad al configurado por sede, luego al previo si está activo, fallback a default/'01'
            payload.co_ven = await resolveActiveCoVen(pool, payload.co_ven, row.co_ven || defaults.co_ven, auditUser);
            await resolveValidClientFks(pool, payload, defaults, row);

            // ── DIAGNÓSTICO COMPLETO DEL PAYLOAD ────────────────────────────
            console.log('[PUT DEBUG] ══ INICIO ACTUALIZACIÓN CLIENTE ══');
            console.log('[PUT DEBUG] co_cli:', co_cli);
            console.log('[PUT DEBUG] row.co_ven:', JSON.stringify(row.co_ven), '| resolved co_ven:', JSON.stringify(payload.co_ven));
            console.log('[PUT DEBUG] validador:', Buffer.isBuffer(row.validador) ? `Buffer(${row.validador.length})` : row.validador);
            console.log('[PUT DEBUG] PAYLOAD COMPLETO (data):', JSON.stringify({
                cli_des: payload.cli_des || payload.descripcion,
                rif: payload.rif,
                telefonos: payload.telefonos,
                email: payload.email,
                direc1: payload.direc1,
                co_zon: payload.co_zon,
                co_ven: payload.co_ven,
                co_mone: payload.co_mone,
                contribuyente: payload.contribuyente,
                contribu_e: payload.contribu_e,
                porc_esp: payload.porc_esp
            }));

            bindClienteUpdate(r, payload, row, new Date(), auditUser, defaults);
            await r.execute('pActualizarCliente');
        });

        return writeResponse(res, outcome, `Sede "${req.query.sede}" no encontrada.`);
    } catch (error) {
        console.error('[CLIENTES PUT FATAL ERROR]:', error);
        res.status(500).json({
            success: false,
            message: 'Error al procesar la actualización del cliente.',
            error: error.message || String(error)
        });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// 6. DELETE /api/v1/clientes/:co_cli — Eliminar cliente (targeted o broadcast)
// ────────────────────────────────────────────────────────────────────────────
/**
 * @swagger
 * /api/v1/clientes/{co_cli}:
 *   delete:
 *     summary: Eliminar (anular) un cliente
 *     tags: [Clientes]
 *     parameters:
 *       - in: path
 *         name: co_cli
 *         required: true
 *         schema: { type: string }
 *       - in: query
 *         name: sede
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Cliente eliminado
 */
router.delete('/:co_cli', async (req, res) => {
    try {
        const { co_cli } = req.params;

        const outcome = await executeWrite(req.query.sede || null, req.sqlAuth, async (pool) => {
            const auditUser = (req.profitUser || req.sqlAuth?.user || '01').substring(0, 10).toUpperCase();

            const check = await pool.request().input('co_cli', sql.VarChar, co_cli).query(
                `SELECT validador FROM saCliente WHERE LTRIM(RTRIM(co_cli)) = LTRIM(RTRIM(@co_cli))`
            );
            if (!check.recordset.length) {
                return { skipped: true, message: 'El cliente no existe en esta sede' };
            }

            const r = new sql.Request(pool);
            r.input('sCo_CliOri', sql.Char(16), co_cli);
            r.input('tsValidador', sql.VarBinary, check.recordset[0].validador);
            r.input('sMaquina', sql.VarChar(60), 'SYNC2K');
            r.input('sCo_Us_Mo', sql.Char(6), auditUser);
            r.input('sCo_Sucu_Mo', sql.Char(6), '01');
            r.input('gRowguid', sql.UniqueIdentifier, null);
            await r.execute('pEliminarCliente');
        });

        return writeResponse(res, outcome, `Sede "${req.query.sede}" no encontrada.`);
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error interno.', error: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// 7. GET /api/v1/clientes/:co_cli/documentos — Documentos pendientes por cobrar
// ────────────────────────────────────────────────────────────────────────────
router.get('/:co_cli/documentos', async (req, res) => {
    try {
        const { co_cli } = req.params;
        const requestedSede = req.query.sede || req.query.sede_id;

        const data = await aggregateRead(req.sqlAuth, async (pool, srv) => {
            if (requestedSede && requestedSede !== 'Todas' && srv.id !== requestedSede && srv.name !== requestedSede) {
                return [];
            }

            const r = await pool.request()
                .input('co_cli', sql.Char(16), padProfit(co_cli, 16))
                .query(`
                    SELECT RTRIM(d.co_tipo_doc) AS co_tipo_doc, 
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
                           ISNULL(CASE WHEN RTRIM(d.co_tipo_doc) = 'FACT' THEN f.otros1 ELSE d.otros1 END, 0) AS otros1,
                           ISNULL(CASE WHEN RTRIM(d.co_tipo_doc) = 'FACT' THEN (
                               SELECT SUM(r.reng_neto)
                               FROM saFacturaVentaReng r
                               WHERE r.doc_num = d.nro_doc
                                 AND LTRIM(RTRIM(r.co_art)) LIKE '09%'
                            ) ELSE 0 END, 0) AS base_islr_default,
                             ISNULL(RTRIM(f.co_ven), RTRIM(d.co_ven)) AS co_ven,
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
                    WHERE LTRIM(RTRIM(d.co_cli)) = LTRIM(RTRIM(@co_cli))
                      AND d.saldo > 0 
                      AND d.anulado = 0
                `);
            return r.recordset.map(d => ({ ...d, co_cli, sede_id: srv.id, sede_nombre: srv.name }));
        });

        // Ordenar por fecha de emisión
        data.sort((a, b) => new Date(a.fec_emis).getTime() - new Date(b.fec_emis).getTime());

        res.status(200).json({ success: true, count: data.length, data });
    } catch (error) {
        res.status(500).json({ success: false, message: 'Error al consultar documentos pendientes del cliente.', error: error.message });
    }
});

// ────────────────────────────────────────────────────────────────────────────
// 8. POST /api/v1/clientes/sync — Sincronización multisede de clientes
// ────────────────────────────────────────────────────────────────────────────
router.post('/sync', async (req, res) => {
    try {
        const servers = getServers();
        if (!servers || servers.length < 2) {
            return res.status(200).json({
                success: true,
                message: 'Se requiere al menos 2 sedes activas para sincronizar.',
                total_synced: 0,
                summary: []
            });
        }

        // 1. Obtener todos los clientes de cada servidor
        const serverCustomers = {};
        const allUniqueCustomers = new Map();

        for (const srv of servers) {
            try {
                const pool = await getPool(srv.id, req.sqlAuth);
                const result = await pool.request().query(
                    `SELECT RTRIM(co_cli) AS co_cli, RTRIM(cli_des) AS cli_des, RTRIM(rif) AS rif,
                            RTRIM(direc1) AS direc1, RTRIM(telefonos) AS telefonos, RTRIM(email) AS email,
                            RTRIM(co_zon) AS co_zon, RTRIM(co_seg) AS co_seg, RTRIM(co_ven) AS co_ven,
                            RTRIM(tip_cli) AS tip_cli, RTRIM(co_mone) AS co_mone, RTRIM(cond_pag) AS cond_pag,
                            RTRIM(co_cta_ingr_egr) AS co_cta_ingr_egr, contrib, contribu_e, porc_esp,
                            RTRIM(tipo_per) AS tipo_per, inactivo
                     FROM saCliente`
                );

                const cliMap = new Map();
                for (const row of result.recordset) {
                    const key = (row.co_cli || '').trim().toUpperCase();
                    if (key) {
                        cliMap.set(key, row);
                        if (!allUniqueCustomers.has(key)) {
                            allUniqueCustomers.set(key, row);
                        }
                    }
                }
                serverCustomers[srv.id] = { server: srv, map: cliMap, pool };
            } catch (err) {
                console.warn(`[SYNC CLIENTES] Error leyendo clientes de sede ${srv.name}:`, err.message);
            }
        }

        // 2. Para cada servidor, detectar cuáles clientes faltan y migrarlos
        const summary = [];
        let totalSynced = 0;
        const auditUser = (req.profitUser || req.sqlAuth?.user || '01').substring(0, 10).toUpperCase();

        for (const srv of servers) {
            const srvData = serverCustomers[srv.id];
            if (!srvData) {
                summary.push({
                    sede_id: srv.id,
                    sede_nombre: srv.name,
                    migrated: 0,
                    errors: ['No se pudo conectar a la base de datos de esta sede.']
                });
                continue;
            }

            const { pool, map } = srvData;
            const defaults = await loadDefaults(pool, srv);
            let migratedCount = 0;
            const errors = [];

            for (const [co_cli, customer] of allUniqueCustomers.entries()) {
                if (!map.has(co_cli)) {
                    try {
                        const dataToInsert = { ...customer };

                        // 1. Validar co_seg en destino
                        const segCheck = await pool.request().input('seg', sql.VarChar, dataToInsert.co_seg || '').query(
                            'SELECT TOP 1 co_seg FROM saSegmento WHERE LTRIM(RTRIM(co_seg)) = LTRIM(RTRIM(@seg))'
                        );
                        dataToInsert.co_seg = segCheck.recordset.length ? dataToInsert.co_seg : defaults.co_seg;

                        // 2. Validar co_zon en destino
                        const zonCheck = await pool.request().input('zon', sql.VarChar, dataToInsert.co_zon || '').query(
                            'SELECT TOP 1 co_zon FROM saZona WHERE LTRIM(RTRIM(co_zon)) = LTRIM(RTRIM(@zon))'
                        );
                        dataToInsert.co_zon = zonCheck.recordset.length ? dataToInsert.co_zon : defaults.co_zon;

                        // 3. Validar co_ven en destino
                        const venCheck = await pool.request().input('ven', sql.VarChar, dataToInsert.co_ven || '').query(
                            'SELECT TOP 1 co_ven FROM saVendedor WHERE LTRIM(RTRIM(co_ven)) = LTRIM(RTRIM(@ven))'
                        );
                        dataToInsert.co_ven = venCheck.recordset.length ? dataToInsert.co_ven : defaults.co_ven;

                        // 4. Validar tip_cli en destino
                        const tipCheck = await pool.request().input('tip', sql.VarChar, dataToInsert.tip_cli || '').query(
                            'SELECT TOP 1 tip_cli FROM saTipoCliente WHERE LTRIM(RTRIM(tip_cli)) = LTRIM(RTRIM(@tip))'
                        );
                        dataToInsert.tip_cli = tipCheck.recordset.length ? dataToInsert.tip_cli : defaults.tip_cli;

                        // 5. Validar cond_pag en destino
                        const condCheck = await pool.request().input('cond', sql.VarChar, dataToInsert.cond_pag || '').query(
                            'SELECT TOP 1 co_cond FROM saCondicionPago WHERE LTRIM(RTRIM(co_cond)) = LTRIM(RTRIM(@cond))'
                        );
                        dataToInsert.cond_pag = condCheck.recordset.length ? dataToInsert.cond_pag : (defaults.co_cond || '01');

                        // 6. Validar co_mone en destino
                        const monCheck = await pool.request().input('mone', sql.VarChar, dataToInsert.co_mone || '').query(
                            'SELECT TOP 1 co_mone FROM saMoneda WHERE LTRIM(RTRIM(co_mone)) = LTRIM(RTRIM(@mone))'
                        );
                        dataToInsert.co_mone = monCheck.recordset.length ? dataToInsert.co_mone : defaults.co_mone;

                        // 7. Cuenta de ingresos
                        dataToInsert.co_cta_ingr_egr = dataToInsert.co_cta_ingr_egr || defaults.co_cta || '01';

                        const r = new sql.Request(pool);
                        bindClienteInsert(r, dataToInsert, defaults, new Date(), auditUser);
                        await r.execute('pInsertarCliente');

                        // Si el cliente original estaba inactivo, asegurar su estado inactivo en destino
                        if (dataToInsert.inactivo) {
                            await pool.request()
                                .input('cli', sql.Char(16), padProfit(co_cli, 16))
                                .query('UPDATE saCliente SET inactivo = 1 WHERE LTRIM(RTRIM(co_cli)) = LTRIM(RTRIM(@cli))');
                        }

                        migratedCount++;
                        totalSynced++;
                        map.set(co_cli, dataToInsert);
                    } catch (err) {
                        errors.push(`Cliente ${co_cli} (${customer.cli_des || customer.descripcion}): ${err.message}`);
                    }
                }
            }

            summary.push({
                sede_id: srv.id,
                sede_nombre: srv.name,
                migrated: migratedCount,
                errors
            });
        }

        return res.status(200).json({
            success: true,
            total_synced: totalSynced,
            summary,
            message: totalSynced > 0
                ? `Sincronización de clientes completada. Se migraron ${totalSynced} clientes.`
                : 'Todas las sucursales ya tienen los clientes sincronizados.'
        });
    } catch (error) {
        console.error('[SYNC CLIENTES FATAL ERROR]:', error);
        res.status(500).json({
            success: false,
            message: 'Error general al sincronizar clientes.',
            error: error.message || String(error)
        });
    }
});

module.exports = router;
