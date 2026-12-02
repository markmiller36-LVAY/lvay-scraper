/* LVAY Coach Stats — private link per team, player leaders form (Nov 22, 2026)
 * Page: /coach-stats/  shortcode [lvay_coach_stats]
 * Link: /coach-stats/?sp=boys_soccer&tm=<school>&k=<hmac>
 * Saved in option lvay_cs_<sport>_<md5(school)>; index in option lvay_cs_index.
 */
if ( ! defined( 'ABSPATH' ) ) return;

function lvay_cs_sports() { return array( 'boys_soccer' => 'Boys Soccer', 'girls_soccer' => 'Girls Soccer' ); }
function lvay_cs_key( $sp, $tm ) { return substr( hash_hmac( 'sha256', $sp . '|' . strtolower( trim( $tm ) ), wp_salt( 'auth' ) . 'lvay_cs' ), 0, 14 ); }
function lvay_cs_opt( $sp, $tm ) { return 'lvay_cs_' . $sp . '_' . md5( strtolower( trim( $tm ) ) ); }
function lvay_cs_page_url() {
	$p = get_page_by_path( 'coach-stats' );
	return $p ? get_permalink( $p ) : home_url( '/coach-stats/' );
}
function lvay_cs_link( $sp, $tm ) {
	return add_query_arg( array( 'sp' => $sp, 'tm' => rawurlencode( $tm ), 'k' => lvay_cs_key( $sp, $tm ) ), lvay_cs_page_url() );
}
function lvay_cs_valid( $sp, $tm, $k ) {
	$sports = lvay_cs_sports();
	return isset( $sports[ $sp ] ) && $tm !== '' && hash_equals( lvay_cs_key( $sp, $tm ), (string) $k );
}
function lvay_cs_schools( $sp ) {
	$tk = 'lvay_cs_schools_' . $sp;
	$c = get_transient( $tk );
	if ( is_array( $c ) ) return $c;
	$r = wp_remote_get( 'https://lvay-scraper.onrender.com/api/schedules/winter/' . $sp . '?season=2027&summary=1', array( 'timeout' => 20 ) );
	$out = array();
	if ( ! is_wp_error( $r ) ) {
		$j = json_decode( wp_remote_retrieve_body( $r ), true );
		foreach ( (array) ( $j['schools'] ?? array() ) as $s ) {
			$out[ $s['school'] ] = array( 'div' => preg_replace( '/^(Non-)?Select\s+/i', '', (string) ( $s['division'] ?? '' ) ), 'dist' => (string) ( $s['district'] ?? '' ), 'rec' => (string) ( $s['record'] ?? '' ) );
		}
	}
	if ( $out ) set_transient( $tk, $out, 6 * HOUR_IN_SECONDS );
	return $out;
}

/* team's played games from the schedules feed, newest first (Nov 22, 2026) */
function lvay_cs_games( $sp, $tm ) {
	$tk = 'lvay_cs_g3_' . md5( $sp . '|' . strtolower( $tm ) );
	$c = get_transient( $tk );
	if ( is_array( $c ) ) return $c;
	$r = wp_remote_get( 'https://lvay-scraper.onrender.com/api/schedules/winter/' . $sp . '?season=2027&school=' . rawurlencode( $tm ), array( 'timeout' => 20 ) );
	$out = array();
	if ( ! is_wp_error( $r ) ) {
		$j = json_decode( wp_remote_retrieve_body( $r ), true );
		$s = null; foreach ( (array) ( $j['schools'] ?? array() ) as $x ) { if ( strtolower( $x['school'] ?? '' ) === strtolower( $tm ) ) $s = $x; }
		foreach ( (array) ( $s['games'] ?? array() ) as $g ) {
			$res = strtoupper( (string) ( $g['result'] ?? '' ) );
			$scored = in_array( $res, array( 'W', 'L', 'T' ), true ); if ( ! $scored ) $res = '';
			$m = array(); $d = (string) ( $g['game_date'] ?? '' );
			if ( preg_match( '#^(\d{1,2})/(\d{1,2})/(\d{4})#', $d, $m ) ) $d = sprintf( '%04d-%02d-%02d', $m[3], $m[1], $m[2] );
			/* Mark (Dec 1, 2026): games played today/earlier show even before LHSAA posts the score */
			if ( ! $scored && ( ! preg_match( '#^\d{4}-\d{2}-\d{2}$#', $d ) || $d > wp_date( 'Y-m-d' ) ) ) continue;
			$o = trim( (string) ( $g['opponent'] ?? '' ) ); if ( $o === '' ) continue;
			$out[] = array( 'k' => $d . '|' . $o, 'd' => $d, 'o' => $o, 'ha' => strtoupper( substr( (string) ( $g['home_away'] ?? '' ), 0, 1 ) ), 'r' => $res, 's' => $scored ? (string) ( $g['score'] ?? '' ) : '', 't' => ! empty( $g['is_district'] ) ? 'dist' : ( ! empty( $g['is_tournament'] ) ? 'tour' : 'reg' ), 'tn' => lvay_cs_tname( $g ) );
		}
		usort( $out, function ( $a, $b ) { return strcmp( $b['d'], $a['d'] ); } );
		set_transient( $tk, $out, 30 * MINUTE_IN_SECONDS );
	}
	return $out;
}

/* ---------- game types + coach-added games (Dec 1, 2026, Mark) ----------
 * Every LHSAA game gets a type from the schedule: District, Tournament (with the host's name) or Regular season.
 * Coaches can change a game's type (option key 'gtype') and add games LHSAA doesn't list (option key 'xgames'). */
function lvay_cs_tname( $g ) {
	if ( empty( $g['is_tournament'] ) ) return '';
	$n = trim( (string) ( $g['tournament'] ?? '' ) );
	if ( $n === '' ) { $h = (string) ( $g['tournament_host'] ?? '' ); $m = array(); if ( preg_match( '/^([^\d(]+)/', $h, $m ) ) $n = trim( $m[1] ) . ' Tournament'; }
	return mb_substr( $n, 0, 60 );
}
function lvay_cs_games_all( $sp, $tm, $cur = null ) {
	if ( null === $cur ) $cur = get_option( lvay_cs_opt( $sp, $tm ), array() );
	if ( ! is_array( $cur ) ) $cur = array();
	$games = lvay_cs_games( $sp, $tm );
	$ov = (array) ( $cur['gtype'] ?? array() );
	$have = array();
	foreach ( $games as $i => $g ) {
		$have[ $g['k'] ] = 1;
		if ( isset( $ov[ $g['k'] ] ) ) { $games[ $i ]['t'] = $ov[ $g['k'] ]['t']; $games[ $i ]['tn'] = $ov[ $g['k'] ]['tn']; $games[ $i ]['tset'] = 1; }
	}
	foreach ( (array) ( $cur['xgames'] ?? array() ) as $x ) {
		if ( empty( $x['k'] ) || isset( $have[ $x['k'] ] ) ) continue;
		if ( isset( $ov[ $x['k'] ] ) ) { $x['t'] = $ov[ $x['k'] ]['t']; $x['tn'] = $ov[ $x['k'] ]['tn']; }
		$x['man'] = 1; $games[] = $x;
	}
	/* coach-entered final score (Dec 1, 2026): only for games LHSAA hasn't scored yet, or games the coach added */
	$xs = (array) ( $cur['xscore'] ?? array() );
	foreach ( $games as $i => $g ) {
		if ( ! isset( $xs[ $g['k'] ] ) ) continue;
		if ( ( $g['r'] ?? '' ) !== '' && empty( $g['man'] ) ) continue;
		$games[ $i ]['r'] = $xs[ $g['k'] ]['r']; $games[ $i ]['s'] = $xs[ $g['k'] ]['s']; $games[ $i ]['sc'] = 1;
	}
	usort( $games, function ( $a, $b ) { return strcmp( $b['d'], $a['d'] ); } );
	return $games;
}
add_action( 'wp_ajax_lvay_cs_game', 'lvay_cs_game_ajax' );
add_action( 'wp_ajax_nopriv_lvay_cs_game', 'lvay_cs_game_ajax' );
function lvay_cs_game_ajax() {
	$sp = sanitize_key( $_POST['sp'] ?? '' );
	$tm = sanitize_text_field( wp_unslash( $_POST['tm'] ?? '' ) );
	$k  = sanitize_text_field( $_POST['k'] ?? '' );
	if ( ! lvay_cs_valid( $sp, $tm, $k ) ) wp_send_json_error( 'This link is not valid. Please use the link LVAY sent you.' );
	$ip = isset( $_SERVER['REMOTE_ADDR'] ) ? (string) $_SERVER['REMOTE_ADDR'] : '';
	$rl = 'lvay_cs_grl_' . md5( $ip ); $n = (int) get_transient( $rl );
	if ( $n > 60 ) wp_send_json_error( 'Too many changes in a short time. Please wait a few minutes.' );
	set_transient( $rl, $n + 1, 10 * MINUTE_IN_SECONDS );
	$t = sanitize_key( $_POST['t'] ?? 'reg' );
	if ( ! in_array( $t, array( 'reg', 'dist', 'tour', 'po', 'scr' ), true ) ) $t = 'reg';
	$tn = $t === 'tour' ? mb_substr( sanitize_text_field( wp_unslash( $_POST['tn'] ?? '' ) ), 0, 60 ) : '';
	$opt = lvay_cs_opt( $sp, $tm );
	$cur = get_option( $opt, array() ); if ( ! is_array( $cur ) ) $cur = array();
	$op = sanitize_key( $_POST['op'] ?? '' ); $gk = '';
	if ( $op === 'add' ) {
		$d = sanitize_text_field( wp_unslash( $_POST['d'] ?? '' ) );
		$o = mb_substr( sanitize_text_field( wp_unslash( $_POST['o'] ?? '' ) ), 0, 60 );
		if ( ! preg_match( '/^\d{4}-\d{2}-\d{2}$/', $d ) || $o === '' ) wp_send_json_error( 'Pick the date and type the opponent.' );
		if ( $d > wp_date( 'Y-m-d', time() + DAY_IN_SECONDS ) ) wp_send_json_error( 'That game has not been played yet.' );
		$ha = in_array( $_POST['ha'] ?? '', array( 'H', 'A', 'N' ), true ) ? $_POST['ha'] : 'H';
		$sa = trim( (string) ( $_POST['sa'] ?? '' ) ); $sb = trim( (string) ( $_POST['sb'] ?? '' ) ); $r = ''; $s = '';
		if ( $sa !== '' && $sb !== '' && is_numeric( $sa ) && is_numeric( $sb ) ) { $sa = max( 0, min( 99, (int) $sa ) ); $sb = max( 0, min( 99, (int) $sb ) ); $r = $sa > $sb ? 'W' : ( $sa < $sb ? 'L' : 'T' ); $s = $sa . '-' . $sb; }
		$gk = $d . '|' . $o;
		$xg = array_values( array_filter( (array) ( $cur['xgames'] ?? array() ), function ( $x ) use ( $gk ) { return ( $x['k'] ?? '' ) !== $gk; } ) );
		if ( count( $xg ) >= 60 ) wp_send_json_error( 'Too many added games.' );
		$xg[] = array( 'k' => $gk, 'd' => $d, 'o' => $o, 'ha' => $ha, 'r' => $r, 's' => $s, 't' => $t, 'tn' => $tn );
		$cur['xgames'] = $xg;
	} elseif ( $op === 'type' ) {
		$gk = mb_substr( sanitize_text_field( wp_unslash( $_POST['gk'] ?? '' ) ), 0, 120 );
		if ( ! preg_match( '/^\d{4}-\d{2}-\d{2}\|.+/', $gk ) ) wp_send_json_error( 'Pick a game first.' );
		$ov = (array) ( $cur['gtype'] ?? array() ); $ov[ $gk ] = array( 't' => $t, 'tn' => $tn );
		$cur['gtype'] = array_slice( $ov, -120, null, true );
	} elseif ( $op === 'score' ) {
		$gk = mb_substr( sanitize_text_field( wp_unslash( $_POST['gk'] ?? '' ) ), 0, 120 );
		if ( ! preg_match( '/^\d{4}-\d{2}-\d{2}\|.+/', $gk ) ) wp_send_json_error( 'Pick a game first.' );
		$xs = (array) ( $cur['xscore'] ?? array() );
		$sa = trim( (string) ( $_POST['sa'] ?? '' ) ); $sb = trim( (string) ( $_POST['sb'] ?? '' ) );
		if ( $sa === '' && $sb === '' ) { unset( $xs[ $gk ] ); }
		elseif ( is_numeric( $sa ) && is_numeric( $sb ) ) { $sa = max( 0, min( 99, (int) $sa ) ); $sb = max( 0, min( 99, (int) $sb ) ); $xs[ $gk ] = array( 'r' => $sa > $sb ? 'W' : ( $sa < $sb ? 'L' : 'T' ), 's' => $sa . '-' . $sb ); }
		else wp_send_json_error( 'Type both scores (your team first).' );
		$cur['xscore'] = array_slice( $xs, -120, null, true );
	} elseif ( $op === 'del' ) {
		$gk = mb_substr( sanitize_text_field( wp_unslash( $_POST['gk'] ?? '' ) ), 0, 120 );
		if ( ! empty( $cur['games'][ $gk ] ) ) wp_send_json_error( 'This game has stats saved. Remove the stats first.' );
		$cur['xgames'] = array_values( array_filter( (array) ( $cur['xgames'] ?? array() ), function ( $x ) use ( $gk ) { return ( $x['k'] ?? '' ) !== $gk; } ) );
		$gk = '';
	} else {
		wp_send_json_error( 'bad' );
	}
	$cur['sp'] = $sp; $cur['tm'] = $tm;
	update_option( $opt, $cur, false );
	wp_send_json_success( array( 'games' => lvay_cs_games_all( $sp, $tm, $cur ), 'gk' => $gk ) );
}

/* ---------- page ---------- */
add_shortcode( 'lvay_coach_stats', function () {
	$sp = sanitize_key( $_GET['sp'] ?? '' );
	$tm = isset( $_GET['tm'] ) ? sanitize_text_field( wp_unslash( rawurldecode( $_GET['tm'] ) ) ) : '';
	$k  = sanitize_text_field( $_GET['k'] ?? '' );
	$css = '<style>
.lvcs{max-width:1000px;margin:0 auto 40px;font-family:Teko,Arial,sans-serif;color:#111}
.lvcs h1{font-family:"Alfa Slab One",serif!important;font-size:34px;line-height:1.1;margin:6px 0 4px;color:#008584}
.lvcs .sub{font-size:22px;margin:0 0 14px;color:#333}
.lvcs .note{font-family:Arial,sans-serif;font-size:15px;line-height:1.45;background:#eef7f7;border-left:5px solid #008584;padding:10px 14px;margin:0 0 16px}
.lvcs .who{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin:0 0 14px}
.lvcs label{display:block;font-size:18px;text-transform:uppercase;letter-spacing:.02em}
.lvcs input{width:100%;box-sizing:border-box;font:16px Arial,sans-serif;padding:8px 9px;border:1px solid #bbb;border-radius:6px}
.lvcs table{width:100%;border-collapse:collapse}
.lvcs th{background:#008584;color:#fff;font-size:16px;line-height:1.05;font-weight:500;text-transform:uppercase;padding:7px 5px;text-align:left;vertical-align:bottom}
.lvcs td{padding:4px 3px;border-bottom:1px solid #e3e3e3;vertical-align:middle}
.lvcs td input{padding:7px 6px}
.lvcs .n{width:50px}.lvcs .sm{width:58px}.lvcs .pos{width:120px}.lvcs td select.pos{font:15px Arial,sans-serif;padding:7px 4px;border:1px solid #bbb;border-radius:6px;background:#fff}.lvcs td.pl{width:auto;min-width:200px}.lvcs td.pl input{width:100%}
.lvcs .x{background:none;border:0;color:#b42318;font-size:22px;cursor:pointer;padding:0 6px}
.lvcs .btns{display:flex;flex-wrap:wrap;gap:10px;margin:14px 0}
.lvcs button.b{font:500 21px Teko,Arial,sans-serif;text-transform:uppercase;padding:9px 18px 6px;border:2px solid #008584;background:#fff;color:#008584;border-radius:6px;cursor:pointer}
.lvcs button.b.go{background:#008584;color:#fff}
.lvcs .msg{font:16px Arial,sans-serif;padding:10px 14px;border-radius:6px;margin:10px 0;display:none}
.lvcs .msg.ok{display:block;background:#e7f6ec;border:1px solid #0a7a3b;color:#0a5a2b}
.lvcs .msg.bad{display:block;background:#fdecea;border:1px solid #b42318;color:#8a1c12}
.lvcs .last{font:14px Arial,sans-serif;color:#666;margin:0 0 10px}
.lvcs .src{display:grid;gap:8px;margin:0 0 16px;padding:12px;border:1px solid #d9dddd;border-radius:8px;background:#fafafa}
.lvcs .ts{margin:26px 0 0}.lvcs .ts h2{font-family:Teko,Arial,sans-serif!important;font-size:28px;font-weight:500;text-transform:uppercase;background:#008584;color:#fff;margin:0;padding:10px 14px 7px;border-radius:8px 8px 0 0}.lvcs .ts .sub2{font:13px Arial,sans-serif;color:#555;margin:6px 0 8px}.lvcs .ts .sc{overflow-x:auto;border:1px solid #d9dddd;border-top:0;border-radius:0 0 8px 8px}.lvcs .ts table{min-width:640px;width:100%!important}.lvcs .ts .ls,.lvcs .ts .key{display:none}
@media(max-width:600px){.lvcs .ts table{min-width:0!important}.lvcs .ts .lf{display:none}.lvcs .ts .ls{display:inline}.lvcs .ts th{font-size:15px;padding:7px 3px;text-align:center}.lvcs .ts td{font-size:14px;padding:7px 3px}.lvcs .ts .key{display:block;font:12px Arial,sans-serif;color:#666;margin:6px 2px 0}}.lvcs .ts .sub2{padding:0 2px}.lvcs .ts th{background:#111;font-size:15px}.lvcs .ts td{font:16px Arial,sans-serif;padding:8px 6px;text-align:center}.lvcs .ts td.l{text-align:left;font-weight:600}.lvcs .ts tr.tot td{background:#eef7f7;font-weight:700;border-top:2px solid #008584}.lvcs .ts .none{font:15px Arial,sans-serif;color:#666;padding:14px;border:1px dashed #ccc;border-radius:8px}
@media(max-width:920px){.lvcs .ts table,.lvcs .ts tbody,.lvcs .ts thead{display:table-row-group!important}.lvcs .ts table{display:table!important}.lvcs .ts thead{display:table-header-group!important}.lvcs .ts tr{display:table-row!important;border:0!important;padding:0!important;margin:0!important;background:none!important}.lvcs .ts td,.lvcs .ts th{display:table-cell!important;grid-column:auto!important}.lvcs .ts td::before{content:none!important}}
.lvcs .byrow{display:flex;gap:8px}.lvcs .byrow input{flex:1;min-width:0}.lvcs .byrow select{flex:0 0 140px;font:16px Arial,sans-serif;padding:8px 6px;border:1px solid #bbb;border-radius:6px;background:#fff}
.lvcs .gpk{position:relative}.lvcs .gpk button{font-family:Arial,sans-serif;cursor:pointer}.lvcs .gpk-b{width:100%;text-align:left;font-size:18px;font-weight:700;padding:11px 40px 11px 12px;border-radius:8px;border:2px solid #bbb;background:#fff;color:#111;position:relative}.lvcs .gpk-b.ok{border-color:#0a7a3b;background:#e7f6ec;color:#0a5a2b}.lvcs .gpk-b.no{border-color:#b42318;background:#fdecea;color:#8a1c12}.lvcs .gpk-b .car{position:absolute;right:14px;top:50%;transform:translateY(-50%);font-size:14px}.lvcs .gpk-l{position:absolute;z-index:20;left:0;right:0;top:calc(100% + 4px);background:#fff;border:1px solid #ccc;border-radius:8px;box-shadow:0 10px 24px rgba(0,0,0,.18);max-height:340px;overflow:auto;padding:4px}.lvcs .gpk-l[hidden]{display:none}.lvcs .gpk-i{display:flex;align-items:center;justify-content:space-between;gap:8px;width:100%;text-align:left;font-size:16px;font-weight:600;padding:11px 12px;margin:3px 0;border-radius:6px;border:1px solid transparent}.lvcs .gpk-i small{font-size:12px;font-weight:700;text-transform:uppercase;white-space:nowrap}.lvcs .gpk-i.ok{background:#e7f6ec;color:#0a5a2b;border-color:#b6e2c4}.lvcs .gpk-i.no{background:#fdecea;color:#8a1c12;border-color:#f3c1bb}.lvcs .gpk-i.tot{background:#f4f4f4;color:#333}.lvcs .gpk-i.on{outline:3px solid #008584}
.lvcs .gm{margin:0 0 12px;padding:12px;border:2px solid #008584;border-radius:8px;background:#eef7f7}.lvcs .gm select{font-size:17px;font-weight:600}.lvcs .gm .gst{font:13px Arial,sans-serif;color:#555;margin:6px 0 0}.lvcs .gm .gst.done{color:#0a7a3b;font-weight:700;font-size:16px}.lvcs .gm select{font-size:18px!important}
.lvcs .src label.mp{display:flex;align-items:center;gap:10px;font-size:22px;text-transform:none;cursor:pointer}.lvcs .src label.mp input{width:22px;height:22px;margin:0;accent-color:#008584}
.lvcs .up{border-top:1px dashed #ccc;padding-top:10px}.lvcs .up .hint{font:13px Arial,sans-serif;color:#555;margin:2px 0 6px}.lvcs .up input[type=file]{border:0;padding:6px 0}#lvcs-have{display:flex;flex-wrap:wrap;gap:6px;margin-top:6px}#lvcs-have a{display:block;width:64px;height:64px;border:1px solid #ccc;border-radius:6px;overflow:hidden;background:#eee;font:12px Arial;color:#333;text-align:center;line-height:64px}#lvcs-have img{width:100%;height:100%;object-fit:cover}
.lvcs select{width:100%;font:16px Arial,sans-serif;padding:8px;border:1px solid #bbb;border-radius:6px;background:#fff}
@media(max-width:920px){
 .lvcs .who{grid-template-columns:1fr}
 .lvcs thead{display:none}
 .lvcs table,.lvcs tbody,.lvcs tr,.lvcs td{display:block;width:auto}
 .lvcs tr{display:grid!important;grid-template-columns:repeat(6,minmax(0,1fr));gap:8px;padding:10px 12px;margin:0 0 12px;border:1px solid #d9dddd;border-radius:10px;background:#fafafa}
 .lvcs td{border:0;padding:0;min-width:0!important;width:auto!important}
 .lvcs td input{width:100%!important;min-width:0;box-sizing:border-box}
 .lvcs td select{width:100%!important;min-width:0;box-sizing:border-box;font-size:16px!important;padding:8px 6px!important}
 .lvcs td[data-l]::before{content:attr(data-l);display:block;font-size:15px;text-transform:uppercase;color:#555}
 .lvcs td:nth-child(1){grid-column:span 1}.lvcs td:nth-child(2){grid-column:span 4}.lvcs td:nth-child(10){grid-column:6;grid-row:1;text-align:right;align-self:end}
 .lvcs td:nth-child(3){grid-column:span 2}.lvcs td:nth-child(4){grid-column:span 4}
 .lvcs td:nth-child(5),.lvcs td:nth-child(6){grid-column:span 3}.lvcs td:nth-child(n+7):nth-child(-n+9){grid-column:span 2}
}
</style>';
	if ( ! lvay_cs_valid( $sp, $tm, $k ) ) {
		return $css . '<div class="lvcs"><h1>Coach Stats</h1><div class="note">This page needs the private link LVAY sent to your team. If your link isn\'t working, text or email Louisiana VS All Y\'all and we\'ll send a new one.</div></div>';
	}
	if ( is_user_logged_in() ) lvay_cs_award_coach( get_current_user_id() ); /* signed-in coach opened a valid team link → Verified Coach (Nov 23, 2026, Mark) */
	/* remember this team's form on the coach's account (shows in the header name menu) */
	if ( is_user_logged_in() && ! current_user_can( 'edit_users' ) ) { $uf = (array) get_user_meta( get_current_user_id(), 'lvay_cs_forms', true ); $has = false; foreach ( $uf as $f ) { if ( is_array( $f ) && ( $f['sp'] ?? '' ) === $sp && strtolower( $f['tm'] ?? '' ) === strtolower( $tm ) ) $has = true; } if ( ! $has ) { $uf[] = array( 'sp' => $sp, 'tm' => $tm ); update_user_meta( get_current_user_id(), 'lvay_cs_forms', array_slice( array_values( array_filter( $uf, 'is_array' ) ), -6 ) ); } }
	$sports = lvay_cs_sports();
	$sch = lvay_cs_schools( $sp );
	$info = $sch[ $tm ] ?? array();
	$cur = get_option( lvay_cs_opt( $sp, $tm ), array() );
	$rows = (array) ( $cur['rows'] ?? array() );
	$games = lvay_cs_games_all( $sp, $tm, $cur );
	$cfg = array(
		'schools' => array_keys( (array) $sch ), 'games' => $games, 'gstats' => (object) ( (array) ( $cur['games'] ?? array() ) ), 'nostats' => (object) ( (array) ( $cur['nostats'] ?? array() ) ), 'roster' => array_values( (array) ( $cur['roster'] ?? array() ) ), 'coaches' => array_values( (array) ( $cur['coaches'] ?? array() ) ), 'roles' => (object) ( (array) ( $cur['roles'] ?? array() ) ), 'role' => (string) ( $cur['role'] ?? '' ),
		'ajax' => admin_url( 'admin-ajax.php' ), 'sp' => $sp, 'tm' => $tm, 'k' => $k,
		'rows' => $rows, 'by' => (string) ( $cur['by'] ?? '' ), 'contact' => (string) ( $cur['contact'] ?? '' ),
		'src' => (string) ( $cur['src'] ?? '' ), 'src_url' => (string) ( $cur['src_url'] ?? '' ), 'note' => (string) ( $cur['note'] ?? '' ),
		'files' => array_values( array_filter( array_map( function ( $id ) { $u = wp_get_attachment_url( $id ); if ( ! $u ) return null; $t = wp_attachment_is_image( $id ) ? wp_get_attachment_image_url( $id, 'thumbnail' ) : ''; return array( 'u' => $u, 't' => $t ); }, (array) ( $cur['files'] ?? array() ) ) ) ),
	);
	ob_start(); ?>
	<?php echo $css; ?>
	<div class="lvcs" id="lvcs">
		<h1><?php echo esc_html( $tm ); ?> — <?php echo esc_html( $sports[ $sp ] ); ?></h1>
		<p class="sub">2026-27 player stats<?php if ( ! empty( $info['div'] ) ) echo ' · ' . esc_html( $info['div'] ) . ( $info['dist'] !== '' ? ', District ' . esc_html( $info['dist'] ) : '' ); ?><?php if ( ! empty( $info['rec'] ) ) echo ' · ' . esc_html( $info['rec'] ); ?></p>
		<div class="note">Coach, thanks for helping! Pick a game, then enter your players' stats for that game: goals, assists, and for keepers, saves, goals against and shutouts. Only list players with stats; leave a box blank if it doesn't apply. Your roster carries over to the next game, so you only type names once. Come back after each game, or catch up on several games at once. Stats feed the LVAY stat leaders.</div>
		<?php if ( ! empty( $cur['updated'] ) ) : ?><p class="last">Last saved <?php echo esc_html( wp_date( 'M j, Y g:i a', (int) $cur['updated'] ) ); ?><?php echo ! empty( $cur['by'] ) ? ' by ' . esc_html( $cur['by'] ) : ''; ?>.</p><?php endif; ?>
		<div class="who">
			<div><label for="lvcs-by">Your name</label><div class="byrow"><input id="lvcs-by" list="lvcs-coaches" autocomplete="name" placeholder="Pick or type your name"><select id="lvcs-role" aria-label="Head coach or assistant"><option value="">HC or Asst?</option><option value="HC">Head Coach</option><option value="Asst">Assistant</option></select></div><datalist id="lvcs-coaches"></datalist></div>
			<div><label for="lvcs-dn">Your LVAY display name</label><input id="lvcs-dn" autocomplete="username" placeholder="The name on your free LVAY account" value="<?php echo esc_attr( is_user_logged_in() ? wp_get_current_user()->display_name : '' ); ?>" data-dns="<?php echo esc_attr( wp_json_encode( (object) ( $cur['dns'] ?? array() ) ) ); ?>"><p class="dnh" style="margin:4px 0 0;font:14px Arial,sans-serif;color:#555">No account yet? <a href="/my-account/?register=1" target="_blank" rel="noopener" style="color:#008584;font-weight:700">Sign up free</a>, then come back and add your display name.</p></div>
			<div><label for="lvcs-ct">Phone or email (in case we have a question)</label><input id="lvcs-ct" autocomplete="tel" placeholder="Optional"></div>
		</div>
		<div class="rst" style="margin:18px 0 14px;padding:14px;border:2px solid #008584;border-radius:12px;background:#f4fbfb"><button type="button" id="lvcs-rbtn" style="font:800 18px Arial,sans-serif;letter-spacing:.03em;text-transform:uppercase;background:#008584;color:#fff;border:0;border-radius:10px;padding:12px 18px;cursor:pointer">Add roster</button><p style="margin:8px 0 0;font:14px/1.4 Arial,sans-serif;color:#333">Enter your whole team once (jersey #, name, grade, position). Your players then show in the Player dropdown for every game.</p><div id="lvcs-rp" hidden></div></div>
		<div class="gm"><p class="gbg" style="margin:0 0 10px;font:800 20px/1.2 Arial,sans-serif;letter-spacing:.02em;text-transform:uppercase;color:#111">Input stats game by game for players</p><label for="lvcs-game">Which game?</label><select id="lvcs-game"></select><p class="gst" id="lvcs-gst"></p>
<style>
.lvcs .gty{margin:12px 0 0}.lvcs .gty label{margin:0 0 4px}
.lvcs .gtr{display:flex;gap:8px;flex-wrap:wrap}
.lvcs .gtr select,.lvcs .gtr input{font:16px Arial,sans-serif;padding:9px 10px;border:1px solid #bbb;border-radius:8px;min-width:200px;flex:1 1 200px;box-sizing:border-box;background:#fff}
.lvcs .gty small{display:block;font:13px/1.4 Arial,sans-serif;color:#555;margin-top:5px}
.lvcs .addg{display:inline-block;margin:14px 0 0;background:#fff;border:2px dashed #008584;color:#008584;font:800 16px Arial,sans-serif;padding:10px 14px;border-radius:10px;cursor:pointer}
.lvcs .addg:hover{background:#eef7f7}
.lvcs .agp{margin:10px 0 0;padding:14px;border:2px solid #008584;border-radius:12px;background:#f4fbfb}
.lvcs .agg{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:10px}
.lvcs .agg label{font-size:17px;margin:0}
.lvcs .agg input,.lvcs .agg select{display:block;width:100%;box-sizing:border-box;font:16px Arial,sans-serif;padding:9px 10px;border:1px solid #bbb;border-radius:8px;margin-top:3px;background:#fff}
.lvcs .agg .ags{display:flex;align-items:center;gap:6px;margin-top:3px}.lvcs .agg .ags input{width:80px;margin:0}
.lvcs .agb{display:flex;gap:10px;margin-top:12px;flex-wrap:wrap}
.lvcs .agb button{font:800 16px Arial,sans-serif;padding:10px 16px;border-radius:10px;cursor:pointer;border:2px solid #008584}
.lvcs .agb .ag-go{background:#008584;color:#fff}.lvcs .agb .ag-x{background:#fff;color:#008584}
.lvcs .agm{font:14px Arial,sans-serif;color:#b00020;margin:8px 0 0}
</style>
<div class="gty" id="lvcs-gty"><label for="lvcs-gt">Game type</label><div class="gtr"><select id="lvcs-gt"><option value="reg">Regular season</option><option value="dist">District</option><option value="tour">Tournament</option><option value="po">Playoffs</option><option value="scr">Scrimmage</option></select><input id="lvcs-gtn" maxlength="60" placeholder="Tournament name"></div><small id="lvcs-gtm"></small><div class="gsc" id="lvcs-gsc" style="display:none;margin-top:12px"><label>Final score <span style="text-transform:none;font-weight:400;color:#666">(until LHSAA posts it)</span></label><div class="gtr" style="align-items:center"><input id="lvcs-sa" inputmode="numeric" maxlength="2" placeholder="Us" style="min-width:0;flex:0 0 80px"> <span>–</span> <input id="lvcs-sb" inputmode="numeric" maxlength="2" placeholder="Them" style="min-width:0;flex:0 0 80px"><button type="button" id="lvcs-scg" class="addg" style="margin:0;border-style:solid">Save score</button></div><small id="lvcs-scm"></small></div></div>
<button type="button" class="addg" id="lvcs-addg">+ Add a game that isn&#39;t listed</button>
<div class="agp" id="lvcs-agp" hidden></div><label id="lvcs-nsw" class="ns" style="display:flex;align-items:center;gap:10px;margin:10px 0 0;font:800 17px Arial,sans-serif;text-transform:uppercase;cursor:pointer;color:#111"><input type="checkbox" id="lvcs-ns" style="width:24px;height:24px;margin:0;accent-color:#0a7a3b"> No stats for this game</label></div>
		<div class="src" id="lvcs-srcbox"><label class="mp"><input type="checkbox" id="lvcs-mp"> MaxPreps is accurate</label><input type="hidden" id="lvcs-src"><input type="hidden" id="lvcs-url"><input type="hidden" id="lvcs-note"><div class="up"><label for="lvcs-files">Or upload an image or photo of your stats</label><input type="file" id="lvcs-files" multiple accept="image/*,application/pdf"><div id="lvcs-have"></div></div></div>
		<table><thead><tr><th>Jersey #</th><th>Player</th><th>Grade</th><th>Position</th><th>Goals</th><th>Assists</th><th>Saves</th><th>Goals Against</th><th>Shutouts</th><th></th></tr></thead><tbody id="lvcs-b"></tbody></table><datalist id="lvcs-roster"></datalist>
		<p class="sohint" style="margin:6px 0 10px;font:13px/1.4 Arial,sans-serif;color:#555"><b>Shutouts:</b> enter 1 for the keeper who played the whole shutout, or .5 for each keeper if two keepers split it.</p><div class="btns"><button type="button" class="b" id="lvcs-add">+ Add player</button></div>
		<div class="btns"><button type="button" class="b go" id="lvcs-save">Save stats</button></div>
		<div class="msg" id="lvcs-msg"></div>
		<div class="ts" id="lvcs-ts"></div>

	</div>
	<script>
	(function(){var C=<?php echo wp_json_encode( $cfg ); ?>;try{var LF=JSON.parse(localStorage.getItem('lvay_cs_forms')||'[]')||[],nm=C.tm+' '+(C.sp==='boys_soccer'?'Boys':'Girls')+' Soccer',u=location.origin+location.pathname+'?sp='+encodeURIComponent(C.sp)+'&tm='+encodeURIComponent(C.tm)+'&k='+encodeURIComponent(C.k);LF=LF.filter(function(f){return f&&f.n!==nm;});LF.unshift({n:nm,u:u});localStorage.setItem('lvay_cs_forms',JSON.stringify(LF.slice(0,6)));}catch(e){}var B=document.getElementById('lvcs-b'),M=document.getElementById('lvcs-msg');
	document.getElementById('lvcs-by').value=C.by||'';var RL=document.getElementById('lvcs-role');C.roles=C.roles||{};RL.value=C.role||C.roles[(C.by||'').toLowerCase()]||'';document.getElementById('lvcs-by').addEventListener('change',function(){var v=C.roles[this.value.trim().toLowerCase()];if(v)RL.value=v;});function coList(){document.getElementById('lvcs-coaches').innerHTML=(C.coaches||[]).map(function(n){return '<option value="'+esc(n)+'"></option>';}).join('');}coList();document.getElementById('lvcs-src').value=C.src||'';var MP=document.getElementById('lvcs-mp');MP.checked=C.src==='maxpreps';MP.addEventListener('change',function(){document.getElementById('lvcs-src').value=MP.checked?'maxpreps':'';});document.getElementById('lvcs-url').value=C.src_url||'';document.getElementById('lvcs-note').value=C.note||'';function have(){var h=document.getElementById('lvcs-have');h.innerHTML=(C.files||[]).length?'<span style="font:13px Arial;width:100%">Already sent:</span>'+(C.files||[]).map(function(f){return '<a href="'+esc(f.u)+'" target="_blank">'+(f.t?'<img src="'+esc(f.t)+'" alt="">':'File')+'</a>';}).join(''):'';}document.getElementById('lvcs-ct').value=C.contact||'';
	var F=[['num','Jersey #','n','numeric'],['n','Player','pl',''],['gr','Grade','sm',''],['pos','Position','pos',''],['g','Goals','sm','numeric'],['a','Assists','sm','numeric'],['sv','Saves','sm','numeric'],['ga','Goals Against','sm','numeric'],['so','Shutouts','sm','numeric']];
	function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
	function addRow(r){r=r||{};var tr=document.createElement('tr');tr.innerHTML=F.map(function(f){var cls=f[0]==='n'?'pl':'';var ph=f[0]==='n'?'First Last':(f[0]==='pos'?'GK, D, M, F':'');if(f[0]==='pos'){var pv=String(r.pos||'').toUpperCase().trim();pv={G:'GK',GOALIE:'GK',KEEPER:'GK',GOALKEEPER:'GK',DEF:'D',DEFENDER:'D',MID:'M',MF:'M',MIDFIELDER:'M',FW:'F',FWD:'F',FORWARD:'F',ST:'F'}[pv]||pv;return '<td data-l="'+f[1]+'"><select class="pos" data-f="pos"><option value="">Position</option>'+[['GK','Goalkeeper'],['D','Defender'],['M','Midfielder'],['F','Forward']].map(function(o){return '<option value="'+o[0]+'"'+(pv===o[0]?' selected':'')+'>'+o[1]+'</option>';}).join('')+'</select></td>';}return '<td class="'+cls+'" data-l="'+f[1]+'"><input class="'+f[2]+'" data-f="'+f[0]+'" value="'+esc(r[f[0]])+'"'+(f[3]?' inputmode="'+(f[0]==='so'?'decimal':'numeric')+'"':'')+(f[0]==='n'?' list="lvcs-roster" autocomplete="off"':'')+' placeholder="'+(f[0]==='n'?'Player Name':ph)+'"></td>';}).join('')+'<td class="xx"><button type="button" class="x" title="Remove">✕</button></td>';B.appendChild(tr);}
	var GS=document.getElementById('lvcs-game'),GT=document.getElementById('lvcs-gst');C.gstats=C.gstats||{};C.nostats=C.nostats||{};function isDone(k){return !!((C.gstats[k]||[]).length||C.nostats[k]);}
	/* team roster: every player the coach has entered (server roster + all game entries); typing a new name adds it next save */
	var RO={};function addRo(r){if(!r||!r.n)return;var k=String(r.n).trim().toLowerCase();if(!k)return;var o=RO[k]||{n:String(r.n).trim()};['num','gr','pos'].forEach(function(f){if(r[f])o[f]=r[f];});RO[k]=o;}
	(C.roster||[]).forEach(addRo);(C.rows||[]).forEach(addRo);Object.keys(C.gstats).sort().forEach(function(k){(C.gstats[k]||[]).forEach(addRo);});
	window.LVCS_RO=function(){return RO;};window.LVCS_SET=function(L){Object.keys(RO).forEach(function(k){delete RO[k];});(L||[]).forEach(addRo);roList();};function roList(){var dl=document.getElementById('lvcs-roster');var a=Object.keys(RO).map(function(k){return RO[k];}).sort(function(x,y){return x.n.localeCompare(y.n);});dl.innerHTML=a.map(function(p){return '<option value="'+esc(p.n)+'">'+(p.num?'#'+esc(p.num)+' ':'')+(p.pos?esc(p.pos):'')+'</option>';}).join('');}
	roList();
	B.addEventListener('change',function(e){var i=e.target;if(!i.matches||!i.matches('input[data-f=n]'))return;var p=RO[i.value.trim().toLowerCase()];if(!p)return;var tr=i.closest('tr');['num','gr','pos'].forEach(function(f){var x=tr.querySelector('[data-f='+f+']');if(x&&!x.value&&p[f])x.value=p[f];});});
	function fmtD(d){var p=String(d).split('-');return p.length===3?(+p[1])+'/'+(+p[2]):d;}
	function roster(){var best=null,bd='';Object.keys(C.gstats).forEach(function(k){var d=k.split('|')[0];if((C.gstats[k]||[]).length&&d>=bd){bd=d;best=C.gstats[k];}});if(!best&&C.rows&&C.rows.length)best=C.rows;if(!best){var a=Object.keys(RO).map(function(k){return RO[k];});return a.map(function(r){return {num:r.num,n:r.n,gr:r.gr,pos:r.pos};});}return (best||[]).map(function(r){return {num:r.num,n:r.n,gr:r.gr,pos:r.pos};});}
	function opts(){var h=(C.games||[]).map(function(g){var done=isDone(g.k);return '<option value="'+esc(g.k)+'">'+(done?'✅ ':'⬜ ')+esc(fmtD(g.d))+' '+(g.ha==='A'?'@ ':'vs ')+esc(g.o)+(g.r?' ('+esc(g.r)+(g.s?' '+esc(g.s):'')+')':' (score not posted yet)')+tlab(g)+'</option>';}).join('');h+='<option value="">Season totals so far (all games)</option>';GS.innerHTML=h;pick();}
	/* ---- game type + add a game (Dec 1, 2026, Mark) ---- */
	function tlab(g){return g.t==='dist'?' · District':g.t==='tour'?' · '+(g.tn||'Tournament'):g.t==='po'?' · Playoffs':g.t==='scr'?' · Scrimmage':'';}
	function gfind(k){return (C.games||[]).filter(function(g){return g.k===k;})[0];}
	var GT2=document.getElementById('lvcs-gt'),GTN=document.getElementById('lvcs-gtn'),GTM=document.getElementById('lvcs-gtm'),GTY=document.getElementById('lvcs-gty');
	function gtSync(){var g=gfind(GS.value);GTY.style.display=g?'block':'none';if(!g)return;GT2.value=g.t||'reg';GTN.value=g.tn||'';GTN.style.display=GT2.value==='tour'?'':'none';var SC=document.getElementById('lvcs-gsc');SC.style.display=(!g.r||g.sc||g.man)?'block':'none';var sp=(g.s||'').split('-');document.getElementById('lvcs-sa').value=(g.r&&sp.length===2)?sp[0]:'';document.getElementById('lvcs-sb').value=(g.r&&sp.length===2)?sp[1]:'';document.getElementById('lvcs-scm').textContent=g.sc?'Score you entered. LHSAA\u2019s official score replaces it once posted.':'';GTM.textContent=g.man?'You added this game. It shows here and on the Statewide Leaders pages.':(g.tset?'':'Filled in from the LHSAA schedule. Change it if it is wrong.');}
	function gpost(o){var f=new FormData();f.append('action','lvay_cs_game');f.append('sp',C.sp);f.append('tm',C.tm);f.append('k',C.k);Object.keys(o).forEach(function(x){f.append(x,o[x]==null?'':o[x]);});return fetch(C.ajax,{method:'POST',body:f,credentials:'same-origin'}).then(function(r){return r.json();}).then(function(j){if(!j||!j.success)throw new Error((j&&j.data)||'Could not save. Please try again.');var v=j.data.gk||GS.value;C.games=j.data.games||C.games;opts();if(v&&gfind(v)){GS.value=v;pick();}gtSync();return j;});}
	function gtSave(){var g=gfind(GS.value);if(!g)return;GTN.style.display=GT2.value==='tour'?'':'none';if(GT2.value==='tour'&&!GTN.value.trim()){GTM.textContent='Type the tournament name, then tap outside the box.';return;}GTM.textContent='Saving…';gpost({op:'type',gk:g.k,t:GT2.value,tn:GTN.value}).then(function(){GTM.textContent='✅ Game type saved.';}).catch(function(e){GTM.textContent=e.message;});}
	GT2.addEventListener('change',gtSave);GTN.addEventListener('change',gtSave);GS.addEventListener('change',gtSync);
	var AB=document.getElementById('lvcs-addg'),AP=document.getElementById('lvcs-agp');
	AB.addEventListener('click',function(){if(!AP.hidden){AP.hidden=true;return;}var td=new Date(),t=td.getFullYear()+'-'+('0'+(td.getMonth()+1)).slice(-2)+'-'+('0'+td.getDate()).slice(-2);
	AP.innerHTML='<div class="agg"><label>Date<input type="date" id="ag-d" max="'+t+'" value="'+t+'"></label><label>Opponent<input id="ag-o" list="ag-sl" maxlength="60" placeholder="School name"></label><label>Where<select id="ag-ha"><option value="H">Home</option><option value="A">Away</option><option value="N">Neutral site</option></select></label><label>Game type<select id="ag-t"><option value="reg">Regular season</option><option value="dist">District</option><option value="tour">Tournament</option><option value="po">Playoffs</option><option value="scr">Scrimmage</option></select></label><label id="ag-tnw" style="display:none">Tournament name<input id="ag-tn" maxlength="60" placeholder="e.g. Gator Cup"></label><label>Final score (optional)<span class="ags"><input id="ag-sa" inputmode="numeric" maxlength="2" placeholder="Us"> – <input id="ag-sb" inputmode="numeric" maxlength="2" placeholder="Them"></span></label></div><datalist id="ag-sl">'+(C.schools||[]).map(function(s){return '<option value="'+esc(s)+'">';}).join('')+'</datalist><div class="agb"><button type="button" class="ag-go" id="ag-go">Add game</button><button type="button" class="ag-x" id="ag-x">Cancel</button></div><p class="agm" id="ag-m"></p>';AP.hidden=false;
	document.getElementById('ag-t').addEventListener('change',function(){document.getElementById('ag-tnw').style.display=this.value==='tour'?'':'none';});
	document.getElementById('ag-x').addEventListener('click',function(){AP.hidden=true;});
	document.getElementById('ag-go').addEventListener('click',function(){var m=document.getElementById('ag-m'),b=this,v=function(i){return document.getElementById(i).value.trim();};if(!v('ag-d')||!v('ag-o')){m.textContent='Pick the date and type the opponent.';return;}if(v('ag-t')==='tour'&&!v('ag-tn')){m.textContent='Type the tournament name.';return;}b.disabled=true;m.textContent='Adding…';gpost({op:'add',d:v('ag-d'),o:v('ag-o'),ha:v('ag-ha'),t:v('ag-t'),tn:v('ag-tn'),sa:v('ag-sa'),sb:v('ag-sb')}).then(function(){AP.hidden=true;GS.dispatchEvent(new Event('change'));pick();}).catch(function(e){m.textContent=e.message;b.disabled=false;});});});
	document.getElementById('lvcs-scg').addEventListener('click',function(){var g=gfind(GS.value),m=document.getElementById('lvcs-scm');if(!g)return;var a=document.getElementById('lvcs-sa').value.trim(),b=document.getElementById('lvcs-sb').value.trim();if((a===''||b==='')&&!(a===''&&b==='')){m.textContent='Type both scores (your team first).';return;}m.textContent='Saving…';gpost({op:'score',gk:g.k,sa:a,sb:b}).then(function(){m.textContent='\u2705 Score saved.';}).catch(function(e){m.textContent=e.message;});});
	setTimeout(gtSync,0);
	/* custom game picker so green/red colors show on every phone */
	var PK=document.createElement('div');PK.className='gpk';GS.style.display='none';GS.parentNode.insertBefore(PK,GS.nextSibling);
	function pick(){var cur=GS.value;var items=[].map.call(GS.options,function(o){var st=o.value?(isDone(o.value)?'ok':'no'):'tot';return {v:o.value,t:o.text.replace(/^(✅|⬜)\s*/,''),st:st};});var sel=items.filter(function(i){return i.v===cur;})[0]||items[0];
	PK.innerHTML='<button type="button" class="gpk-b '+(sel?sel.st:'')+'">'+(sel?(sel.st==='ok'?'✅ ':sel.st==='no'?'❌ ':'')+esc(sel.t):'')+'<span class="car">▾</span></button><div class="gpk-l" hidden>'+items.map(function(i){return '<button type="button" class="gpk-i '+i.st+(i.v===cur?' on':'')+'" data-v="'+esc(i.v)+'"><span>'+(i.st==='ok'?'✅ ':i.st==='no'?'❌ ':'')+esc(i.t)+'</span>'+(i.st==='ok'?'<small>Stats in</small>':i.st==='no'?'<small>No stats yet</small>':'')+'</button>';}).join('')+'</div>';}
	PK.addEventListener('click',function(e){var b=e.target.closest('button');if(!b)return;var L=PK.querySelector('.gpk-l');if(b.classList.contains('gpk-b')){L.hidden=!L.hidden;return;}if(b.classList.contains('gpk-i')){GS.value=b.getAttribute('data-v');GS.dispatchEvent(new Event('change'));pick();}});
	document.addEventListener('click',function(e){if(!PK.contains(e.target)){var L=PK.querySelector('.gpk-l');if(L)L.hidden=true;}});
	function load(){var k=GS.value,rows=k?C.gstats[k]:C.rows,saved=rows&&rows.length;B.innerHTML='';(saved?rows:[{},{},{}]).forEach(addRow);GT.className='gst'+(saved?' done':'');GT.textContent=saved?'✅ Stats saved for this '+(k?'game':'entry')+'. Change anything and save again to update.':(k?'No stats saved for this game yet.'+(Object.keys(RO).length?' Tap a Player box to pick from your roster, or type a new name.':''):'Use this only if you\'d rather send season totals instead of game-by-game.');nsSync();}
	function nsSync(){var k=GS.value,ns=document.getElementById('lvcs-ns'),w=document.getElementById('lvcs-nsw');if(!ns)return;w.style.display=k?'flex':'none';ns.checked=!!(k&&C.nostats[k]&&!(C.gstats[k]||[]).length);document.querySelector('.lvcs').classList.toggle('nsg',ns.checked);if(ns.checked){GT.className='gst done';GT.textContent='✅ Marked: no stats for this game.';}}
	document.addEventListener('change',function(e){if(e.target&&e.target.id==='lvcs-ns')document.querySelector('.lvcs').classList.toggle('nsg',e.target.checked);});
	function teamStats(){var el=document.getElementById('lvcs-ts'),T={},keys=Object.keys(C.gstats).filter(function(k){return (C.gstats[k]||[]).length;});keys.forEach(function(k){(C.gstats[k]||[]).forEach(function(r){var n=String(r.n||'').trim(),id=n.toLowerCase();if(!id)return;var t=T[id]||(T[id]={num:'',n:n,pos:'',gp:0,g:0,a:0,sv:0,ga:0,so:0});if(r.num)t.num=r.num;if(r.pos){var pv=String(r.pos).toUpperCase().trim();t.pos={G:'GK',GOALIE:'GK',KEEPER:'GK',GOALKEEPER:'GK',DEF:'D',DEFENDER:'D',MID:'M',MF:'M',MIDFIELDER:'M',FW:'F',FWD:'F',FORWARD:'F',ST:'F'}[pv]||pv;}t.gp++;['g','a','sv','ga','so'].forEach(function(f){t[f]+=(f==='so'?parseFloat(r[f]):parseInt(r[f],10))||0;});});});var src=keys.length?'from '+keys.length+' game'+(keys.length>1?'s':'')+' entered':'';if(!keys.length&&C.rows&&C.rows.length){C.rows.forEach(function(r){var id=String(r.n||'').toLowerCase();if(!id)return;T[id]={num:r.num||'',n:r.n,pos:r.pos||'',gp:'',g:parseInt(r.g,10)||0,a:parseInt(r.a,10)||0,sv:parseInt(r.sv,10)||0,ga:parseInt(r.ga,10)||0,so:parseFloat(r.so)||0};});src='season totals you entered';}var L=Object.keys(T).map(function(k){return T[k];}).sort(function(x,y){return (y.g-x.g)||(y.a-x.a)||x.n.localeCompare(y.n);});if(!L.length){el.innerHTML='<h2>'+esc(C.tm)+' Team Stats</h2><div class="none">Your season stats will show here once you save your first game.</div>';return;}var S={g:0,a:0,sv:0,ga:0,so:0};L.forEach(function(t){['g','a','sv','ga','so'].forEach(function(f){S[f]+=t[f];});});var h='<h2>'+esc(C.tm)+' Team Stats</h2><p class="sub2">Season totals '+esc(src)+'. Updates every time you save.</p><div class="sc"><table><thead><tr><th><span class=\"lf\">Jersey #</span><span class=\"ls\">#</span></th><th><span class=\"lf\">Player</span><span class=\"ls\">Player</span></th><th><span class=\"lf\">Position</span><span class=\"ls\">Pos</span></th><th><span class=\"lf\">Goals</span><span class=\"ls\">G</span></th><th><span class=\"lf\">Assists</span><span class=\"ls\">A</span></th><th><span class=\"lf\">Saves</span><span class=\"ls\">SV</span></th><th><span class=\"lf\">Goals Against</span><span class=\"ls\">GA</span></th><th><span class=\"lf\">Shutouts</span><span class=\"ls\">SO</span></th></tr></thead><tbody>'+L.map(function(t){return '<tr><td>'+esc(t.num)+'</td><td class="l">'+esc(t.n)+'</td><td>'+esc(t.pos)+'</td><td>'+t.g+'</td><td>'+t.a+'</td><td>'+(t.sv||'')+'</td><td>'+(t.ga||t.sv?t.ga:'')+'</td><td>'+(t.so||'')+'</td></tr>';}).join('')+'<tr class="tot"><td></td><td class="l">Team</td><td></td><td>'+S.g+'</td><td>'+S.a+'</td><td>'+S.sv+'</td><td>'+S.ga+'</td><td>'+S.so+'</td></tr></tbody></table></div><p class=\"key\">G = goals · A = assists · SV = saves · GA = goals against · SO = shutouts</p>';el.innerHTML=h;}
	opts();(function(){var first='';(C.games||[]).some(function(g){if(!isDone(g.k)){first=g.k;return true;}});if(!first&&C.games&&C.games.length)first=C.games[0].k;if(!(C.games||[]).length&&C.rows&&C.rows.length)first='';GS.value=first;})();load();GS.addEventListener('change',load);pick();have();teamStats();
	B.addEventListener('click',function(e){if(e.target.closest('.x')){e.target.closest('tr').remove();if(!B.children.length)addRow();}});
	document.getElementById('lvcs-add').onclick=function(){addRow();B.lastElementChild.querySelector('[data-f=n]').focus();};
	document.getElementById('lvcs-save').onclick=function(){var btn=this,rows=[];[].forEach.call(B.children,function(tr){var r={};tr.querySelectorAll('input,select').forEach(function(i){r[i.dataset.f]=i.value.trim();});if(r.n)rows.push(r);});
	var by=document.getElementById('lvcs-by').value.trim();M.className='msg';if(!by){M.className='msg bad';M.textContent='Please add your name so we know who sent the stats.';return;}var dn=document.getElementById('lvcs-dn').value.trim();if(!dn){M.className='msg bad';M.textContent='Please add your LVAY display name. No account yet? Tap "Sign up free" under that box.';return;}if(GS.value){var halves=rows.filter(function(r){return parseFloat(r.so)===0.5;}).length;if(halves===1||halves>2){M.className='msg bad';M.textContent=halves===1?'You entered a .5 shutout for one keeper. A split shutout needs .5 for both keepers who played.':'Only two keepers can split a shutout (.5 each).';return;}}var src=document.getElementById('lvcs-src').value,FI=document.getElementById('lvcs-files').files;if(FI.length>6){M.className='msg bad';M.textContent='Please send 6 photos or fewer at a time.';return;}var NSC=document.getElementById('lvcs-ns'),nsOn=!!(NSC&&NSC.checked&&GS.value);if(!nsOn&&!rows.length&&!FI.length&&!(src==='maxpreps'||src==='other')){M.className='msg bad';M.textContent='Add at least one player, check MaxPreps is accurate, or upload a photo of your stats.';return;}
	btn.disabled=true;btn.textContent='Saving…';var fd=new FormData();fd.append('action','lvay_cs_save');fd.append('sp',C.sp);fd.append('tm',C.tm);fd.append('k',C.k);fd.append('by',by);fd.append('dn',dn);fd.append('contact',document.getElementById('lvcs-ct').value.trim());fd.append('rows',JSON.stringify(nsOn?[]:rows));fd.append('gk',GS.value);if(nsOn)fd.append('ns','1');fd.append('role',RL.value);fd.append('src',src);fd.append('src_url',document.getElementById('lvcs-url').value.trim());fd.append('note',document.getElementById('lvcs-note').value.trim());for(var fi=0;fi<FI.length;fi++)fd.append('files[]',FI[fi]);if(FI.length)btn.textContent='Uploading…';
	fetch(C.ajax,{method:'POST',body:fd,credentials:'same-origin'}).then(function(r){return r.json()}).then(function(j){btn.disabled=false;btn.textContent='Save stats';if(j&&j.success){if(RL.value)C.roles[by.toLowerCase()]=RL.value;C.coaches=C.coaches||[];if(C.coaches.map(function(x){return x.toLowerCase();}).indexOf(by.toLowerCase())<0){C.coaches.push(by);coList();}rows.forEach(addRo);roList();if(nsOn){var kp=GS.value;C.nostats[kp]=1;delete C.gstats[kp];opts();GS.value=kp;if(typeof pick==='function')pick();nsSync();}else if(rows.length){if(GS.value)delete C.nostats[GS.value];if(GS.value)C.gstats[GS.value]=rows;else C.rows=rows;var keep=GS.value;opts();GS.value=keep;GT.className='gst done';GT.textContent='✅ Stats saved for this '+(keep?'game':'entry')+'.';teamStats();}if(j.data&&j.data.files){C.files=j.data.files;have();}document.getElementById('lvcs-files').value='';M.className='msg ok';M.textContent='Saved! Thank you, coach. '+(FI.length?FI.length+' photo'+(FI.length>1?'s':'')+' received. ':'')+(nsOn?'This game is marked as no stats. ':rows.length?rows.length+' player'+(rows.length>1?'s':'')+' on file. ':FI.length?'':'We\'ll pull your stats from there. ')+'You can come back to this link anytime to update.';}else{M.className='msg bad';M.textContent=(j&&j.data)||'Something went wrong. Please try again.';}}).catch(function(){btn.disabled=false;btn.textContent='Save stats';M.className='msg bad';M.textContent='Could not reach the site. Check your connection and try again.';});};
	})();
	</script>
	<?php return ob_get_clean();
} );

/* ---------- save ---------- */
function lvay_cs_save() {
	$sp = sanitize_key( $_POST['sp'] ?? '' );
	$tm = sanitize_text_field( wp_unslash( $_POST['tm'] ?? '' ) );
	$k  = sanitize_text_field( $_POST['k'] ?? '' );
	if ( ! lvay_cs_valid( $sp, $tm, $k ) ) wp_send_json_error( 'This link is not valid. Please use the link LVAY sent you.' );
	$ip = isset( $_SERVER['REMOTE_ADDR'] ) ? (string) $_SERVER['REMOTE_ADDR'] : '';
	$rl = 'lvay_cs_rl_' . md5( $ip );
	$n = (int) get_transient( $rl );
	if ( $n > 40 ) wp_send_json_error( 'Too many saves in a short time. Please wait a few minutes.' );
	set_transient( $rl, $n + 1, 10 * MINUTE_IN_SECONDS );
	$raw = json_decode( wp_unslash( $_POST['rows'] ?? '[]' ), true );
	$rows = array();
	$numf = array( 'g', 'a', 'sv', 'ga', 'so' );
	$gk = mb_substr( sanitize_text_field( wp_unslash( $_POST['gk'] ?? '' ) ), 0, 120 );
	if ( $gk !== '' && ! preg_match( '/^\d{4}-\d{2}-\d{2}\|.+/', $gk ) ) $gk = '';
	foreach ( (array) $raw as $r ) {
		if ( count( $rows ) >= 60 ) break;
		$name = sanitize_text_field( (string) ( $r['n'] ?? '' ) );
		if ( $name === '' ) continue;
		$x = array( 'n' => mb_substr( $name, 0, 60 ), 'num' => mb_substr( sanitize_text_field( (string) ( $r['num'] ?? '' ) ), 0, 4 ), 'gr' => lvay_cs_grade( sanitize_text_field( (string) ( $r['gr'] ?? '' ) ) ), 'pos' => mb_substr( strtoupper( sanitize_text_field( (string) ( $r['pos'] ?? '' ) ) ), 0, 6 ) );
		foreach ( $numf as $f ) { $v = trim( (string) ( $r[ $f ] ?? '' ) ); $x[ $f ] = ( $v === '' ) ? '' : ( $f === 'so' ? lvay_cs_half( $v, $gk !== '' ) : max( 0, min( 999, (int) $v ) ) ); }
		$rows[] = $x;
	}
	if ( $gk !== '' ) { $halves = count( array_filter( $rows, function ( $x ) { return isset( $x['so'] ) && $x['so'] !== '' && (float) $x['so'] === 0.5; } ) ); if ( $halves === 1 || $halves > 2 ) wp_send_json_error( $halves === 1 ? 'A split shutout needs .5 for both keepers who played.' : 'Only two keepers can split a shutout (.5 each).' ); }
	$src = sanitize_key( $_POST['src'] ?? '' ); if ( ! in_array( $src, array( '', 'maxpreps', 'maxpreps_old', 'other' ), true ) ) $src = '';
	/* photos / screenshots / PDFs from the coach (Nov 22, 2026) */
	$newfiles = array();
	if ( ! empty( $_FILES['files']['name'] ) && is_array( $_FILES['files']['name'] ) ) {
		require_once ABSPATH . 'wp-admin/includes/file.php'; require_once ABSPATH . 'wp-admin/includes/media.php'; require_once ABSPATH . 'wp-admin/includes/image.php';
		$okm = array( 'image/jpeg', 'image/png', 'image/gif', 'image/webp', 'image/heic', 'image/heif', 'application/pdf' );
		$allow = function ( $m ) { $m['heic'] = 'image/heic'; $m['heif'] = 'image/heif'; return $m; };
		add_filter( 'upload_mimes', $allow );
		$cnt = min( 6, count( $_FILES['files']['name'] ) );
		for ( $i = 0; $i < $cnt; $i++ ) {
			if ( ! empty( $_FILES['files']['error'][ $i ] ) ) continue;
			if ( (int) $_FILES['files']['size'][ $i ] > 15 * 1024 * 1024 ) continue;
			$ft = wp_check_filetype_and_ext( $_FILES['files']['tmp_name'][ $i ], $_FILES['files']['name'][ $i ] );
			$mt = $ft['type'] ? $ft['type'] : ( function_exists( 'mime_content_type' ) ? mime_content_type( $_FILES['files']['tmp_name'][ $i ] ) : '' );
			if ( ! in_array( $mt, $okm, true ) ) continue;
			$_FILES['lvcs_one'] = array( 'name' => sanitize_file_name( 'coach-stats-' . $sp . '-' . sanitize_title( $tm ) . '-' . $_FILES['files']['name'][ $i ] ), 'type' => $mt, 'tmp_name' => $_FILES['files']['tmp_name'][ $i ], 'error' => 0, 'size' => $_FILES['files']['size'][ $i ] );
			$pg = get_page_by_path( 'coach-stats' );
			$aid = media_handle_upload( 'lvcs_one', $pg ? $pg->ID : 0, array( 'post_title' => $tm . ' ' . ( $sp === 'boys_soccer' ? 'boys' : 'girls' ) . ' soccer stats (coach upload)' ), array( 'test_form' => false, 'mimes' => array( 'jpg|jpeg|jpe' => 'image/jpeg', 'png' => 'image/png', 'gif' => 'image/gif', 'webp' => 'image/webp', 'heic' => 'image/heic', 'heif' => 'image/heif', 'pdf' => 'application/pdf' ) ) );
			if ( ! is_wp_error( $aid ) ) $newfiles[] = (int) $aid;
		}
		remove_filter( 'upload_mimes', $allow );
		if ( ! $newfiles ) wp_send_json_error( 'We could not read that file. Please send a photo (JPG/PNG) or a PDF.' );
	}
	if ( ! $rows && ! $newfiles && empty( $_POST['ns'] ) && ! in_array( $src, array( 'maxpreps', 'other' ), true ) ) wp_send_json_error( 'Add at least one player, send a photo, or choose where your stats are kept.' );
	$opt = lvay_cs_opt( $sp, $tm );
	$cur = get_option( $opt, array() );
	$hist = (array) ( $cur['hist'] ?? array() );
	if ( $rows ) { array_unshift( $hist, array( 'at' => time(), 'by' => mb_substr( sanitize_text_field( wp_unslash( $_POST['by'] ?? '' ) ), 0, 60 ), 'gk' => $gk, 'n' => count( $rows ) ) ); $hist = array_slice( $hist, 0, 30 ); }
	$gst = (array) ( $cur['games'] ?? array() );
	$roster = (array) ( $cur['roster'] ?? array() );
	foreach ( $rows as $r ) { $rk = strtolower( $r['n'] ); $o = $roster[ $rk ] ?? array( 'n' => $r['n'] ); foreach ( array( 'num', 'gr', 'pos' ) as $f ) { if ( $r[ $f ] !== '' ) $o[ $f ] = $r[ $f ]; } $roster[ $rk ] = $o; }
	if ( count( $roster ) > 80 ) $roster = array_slice( $roster, -80, null, true );
	if ( $gk !== '' && $rows ) { $gst[ $gk ] = $rows; }
	$nst = (array) ( $cur['nostats'] ?? array() );
	if ( $gk !== '' ) { if ( ! empty( $_POST['ns'] ) ) { $nst[ $gk ] = 1; unset( $gst[ $gk ] ); } elseif ( $rows ) { unset( $nst[ $gk ] ); } }
	$new = array(
		'coaches' => ( function () use ( $cur ) { $l = (array) ( $cur['coaches'] ?? array() ); $b = mb_substr( sanitize_text_field( wp_unslash( $_POST['by'] ?? '' ) ), 0, 60 ); if ( $b !== '' && ! in_array( strtolower( $b ), array_map( 'strtolower', $l ), true ) ) $l[] = $b; return array_slice( $l, -10 ); } )(),
		'role' => in_array( $_POST['role'] ?? '', array( 'HC', 'Asst' ), true ) ? $_POST['role'] : '',
		'roles' => ( function () use ( $cur ) { $m = (array) ( $cur['roles'] ?? array() ); $b = strtolower( mb_substr( sanitize_text_field( wp_unslash( $_POST['by'] ?? '' ) ), 0, 60 ) ); $r = $_POST['role'] ?? ''; if ( $b !== '' && in_array( $r, array( 'HC', 'Asst' ), true ) ) $m[ $b ] = $r; return array_slice( $m, -10, null, true ); } )(),
		'nostats' => $nst,
		'games' => $gst, 'roster' => $roster, 'sp' => $sp, 'tm' => $tm, 'rows' => ( $gk === '' && $rows ) ? $rows : (array) ( $cur['rows'] ?? array() ), 'updated' => time(), 'ip' => $ip, 'uid' => get_current_user_id(),
		'by' => mb_substr( sanitize_text_field( wp_unslash( $_POST['by'] ?? '' ) ), 0, 60 ),
		'dn' => mb_substr( sanitize_text_field( wp_unslash( $_POST['dn'] ?? '' ) ), 0, 60 ),
		'dn_uid' => ( function () { $d = trim( sanitize_text_field( wp_unslash( $_POST['dn'] ?? '' ) ) ); if ( $d === '' ) return 0; $u = get_user_by( 'login', $d ); if ( ! $u ) { $q = get_users( array( 'search' => $d, 'search_columns' => array( 'display_name', 'user_login', 'user_nicename' ), 'number' => 1, 'fields' => 'ID' ) ); return $q ? (int) $q[0] : 0; } return (int) $u->ID; } )(),
		'dns' => ( function () use ( $cur ) { $m = (array) ( $cur['dns'] ?? array() ); $b = strtolower( mb_substr( sanitize_text_field( wp_unslash( $_POST['by'] ?? '' ) ), 0, 60 ) ); $d = mb_substr( sanitize_text_field( wp_unslash( $_POST['dn'] ?? '' ) ), 0, 60 ); if ( $b !== '' && $d !== '' ) $m[ $b ] = $d; return array_slice( $m, -10, null, true ); } )(),
		'contact' => mb_substr( sanitize_text_field( wp_unslash( $_POST['contact'] ?? '' ) ), 0, 80 ),
		'saves' => (int) ( $cur['saves'] ?? 0 ) + 1, 'hist' => $hist,
		'files' => array_slice( array_merge( (array) ( $cur['files'] ?? array() ), $newfiles ), -20 ),
		'src' => $src, 'src_url' => esc_url_raw( mb_substr( trim( wp_unslash( $_POST['src_url'] ?? '' ) ), 0, 300 ) ), 'note' => mb_substr( sanitize_text_field( wp_unslash( $_POST['note'] ?? '' ) ), 0, 300 ),
	);
	update_option( $opt, $new, false );
	delete_transient( 'lvay_cs_lb_' . $sp );
	if ( ! empty( $new['dn_uid'] ) && ! user_can( (int) $new['dn_uid'], 'edit_users' ) ) { $fu = (int) $new['dn_uid']; $uf = (array) get_user_meta( $fu, 'lvay_cs_forms', true ); $hv = false; foreach ( $uf as $f ) { if ( is_array( $f ) && ( $f['sp'] ?? '' ) === $sp && strtolower( $f['tm'] ?? '' ) === strtolower( $tm ) ) $hv = true; } if ( ! $hv ) { $uf[] = array( 'sp' => $sp, 'tm' => $tm ); update_user_meta( $fu, 'lvay_cs_forms', array_slice( array_values( array_filter( $uf, 'is_array' ) ), -6 ) ); } }
	$idx = get_option( 'lvay_cs_index', array() );
	$idx[ $opt ] = array( 'sp' => $sp, 'tm' => $tm, 'updated' => $new['updated'], 'by' => $new['by'], 'players' => count( array_unique( array_map( 'strtolower', array_merge( array_column( (array) $new['rows'], 'n' ), ...array_map( function ( $x ) { return array_column( (array) $x, 'n' ); }, array_values( array_merge( array( array() ), $new['games'] ) ) ) ) ) ) ), 'gms' => count( $new['games'] ), 'src' => $src, 'src_url' => $new['src_url'], 'files' => count( $new['files'] ) );
	update_option( 'lvay_cs_index', $idx, false );
	wp_send_json_success( array( 'players' => count( $rows ), 'files' => array_values( array_filter( array_map( function ( $id ) { $u = wp_get_attachment_url( $id ); if ( ! $u ) return null; return array( 'u' => $u, 't' => wp_attachment_is_image( $id ) ? wp_get_attachment_image_url( $id, 'thumbnail' ) : '' ); }, $new['files'] ) ) ) ) );
}
add_action( 'wp_ajax_lvay_cs_save', 'lvay_cs_save' );
add_action( 'wp_ajax_nopriv_lvay_cs_save', 'lvay_cs_save' );

/* ---------- staff: links JSON for texting ---------- */
add_action( 'wp_ajax_lvay_cs_links', function () {
	if ( ! current_user_can( 'manage_options' ) ) wp_send_json_error( 'no' );
	$sp = sanitize_key( $_REQUEST['sp'] ?? '' );
	$names = json_decode( wp_unslash( $_REQUEST['names'] ?? '[]' ), true );
	if ( ! is_array( $names ) || ! $names ) $names = array_keys( lvay_cs_schools( $sp ) );
	$out = array();
	foreach ( $names as $n ) { $n = sanitize_text_field( (string) $n ); if ( $n !== '' ) $out[ $n ] = lvay_cs_link( $sp, $n ); }
	wp_send_json_success( $out );
} );

/* ---------- staff: admin page ---------- */
add_action( 'admin_menu', function () {
	add_menu_page( 'Coach Stats', 'Coach Stats', 'manage_options', 'lvay-coach-stats', 'lvay_cs_admin', 'dashicons-clipboard', 59 );
} );
function lvay_cs_admin() {
	$sports = lvay_cs_sports();
	$idx = get_option( 'lvay_cs_index', array() );
	uasort( $idx, function ( $a, $b ) { return ( $b['updated'] ?? 0 ) - ( $a['updated'] ?? 0 ); } );
	$view = sanitize_text_field( wp_unslash( $_GET['view'] ?? '' ) );
	echo '<div class="wrap"><h1>Coach Stats</h1><p>Stats coaches sent through their private team links. ' . count( $idx ) . ' team(s) so far.</p>';
	if ( $view && isset( $idx[ $view ] ) ) {
		$d = get_option( $view, array() );
		echo '<h2>' . esc_html( $d['tm'] ?? '' ) . ' — ' . esc_html( $sports[ $d['sp'] ?? '' ] ?? '' ) . '</h2><p>Saved ' . esc_html( wp_date( 'M j, Y g:i a', (int) ( $d['updated'] ?? 0 ) ) ) . ' by ' . esc_html( $d['by'] ?? '' ) . ( ! empty( $d['role'] ) ? ' (' . esc_html( $d['role'] === 'HC' ? 'Head Coach' : 'Assistant' ) . ')' : '' ) . ( ! empty( $d['contact'] ) ? ' (' . esc_html( $d['contact'] ) . ')' : '' ) . ' · saves: ' . (int) ( $d['saves'] ?? 0 ) . '</p>' . ( ! empty( $d['src'] ) || ! empty( $d['src_url'] ) || ! empty( $d['note'] ) ? '<p><b>Stats source:</b> ' . esc_html( array( '' => 'Entered here', 'maxpreps' => 'MaxPreps is accurate', 'maxpreps_old' => 'MaxPreps out of date; entered here', 'other' => 'Somewhere else' )[ $d['src'] ?? '' ] ?? '' ) . ( ! empty( $d['src_url'] ) ? ' — <a href="' . esc_url( $d['src_url'] ) . '" target="_blank">' . esc_html( $d['src_url'] ) . '</a>' : '' ) . ( ! empty( $d['note'] ) ? '<br><b>Note:</b> ' . esc_html( $d['note'] ) : '' ) . '</p>' : '' );
		if ( ! empty( $d['files'] ) ) { echo '<p><b>Photos / files the coach sent:</b></p><p>'; foreach ( (array) $d['files'] as $fid ) { $u = wp_get_attachment_url( $fid ); if ( ! $u ) continue; echo '<a href="' . esc_url( $u ) . '" target="_blank" style="display:inline-block;margin:0 8px 8px 0">' . ( wp_attachment_is_image( $fid ) ? wp_get_attachment_image( $fid, 'medium', false, array( 'style' => 'max-width:260px;height:auto;border:1px solid #ccc' ) ) : 'File #' . (int) $fid ) . '</a>'; } echo '</p>'; }
		/* game-by-game + season totals (Nov 22, 2026) */
		$tbl = function ( $rows, $cap ) { echo '<h3 style="margin:18px 0 6px">' . esc_html( $cap ) . '</h3><table class="widefat striped" style="max-width:900px"><thead><tr><th>Jersey #</th><th>Player</th><th>Grade</th><th>Position</th><th>Games Played</th><th>Goals</th><th>Assists</th><th>Saves</th><th>Goals Against</th><th>Shutouts</th></tr></thead><tbody>'; foreach ( (array) $rows as $r ) { echo '<tr>'; foreach ( array( 'num', 'n', 'gr', 'pos', 'gp', 'g', 'a', 'sv', 'ga', 'so' ) as $f ) echo '<td>' . esc_html( (string) ( $r[ $f ] ?? '' ) ) . '</td>'; echo '</tr>'; } echo '</tbody></table>'; };
		$gms = (array) ( $d['games'] ?? array() ); krsort( $gms );
		if ( $gms ) {
			$tot = array();
			foreach ( $gms as $gk => $grows ) { foreach ( (array) $grows as $r ) { $key = strtolower( trim( $r['n'] ?? '' ) ); if ( $key === '' ) continue; if ( ! isset( $tot[ $key ] ) ) $tot[ $key ] = array( 'num' => $r['num'] ?? '', 'n' => $r['n'], 'gr' => $r['gr'] ?? '', 'pos' => $r['pos'] ?? '', 'gp' => 0, 'g' => 0, 'a' => 0, 'sv' => 0, 'ga' => 0, 'so' => 0 ); $tot[ $key ]['gp']++; foreach ( array( 'g', 'a', 'sv', 'ga', 'so' ) as $f ) $tot[ $key ][ $f ] += ( $f === 'so' ? (float) ( $r[ $f ] ?? 0 ) : (int) ( $r[ $f ] ?? 0 ) ); } }
			uasort( $tot, function ( $a, $b ) { return ( $b['g'] - $a['g'] ) ?: ( $b['a'] - $a['a'] ); } );
			$tbl( $tot, 'Season totals from ' . count( $gms ) . ' game(s) entered' );
			foreach ( $gms as $gk => $grows ) { list( $gd, $go ) = array_pad( explode( '|', $gk, 2 ), 2, '' ); $tbl( $grows, wp_date( 'M j', strtotime( $gd . ' 12:00' ) ) . ' vs ' . $go ); }
		}
		if ( ! empty( $d['rows'] ) ) $tbl( $d['rows'], 'Season totals the coach typed in' );
		echo '<p>';
		echo '<a href="' . esc_url( admin_url( 'admin.php?page=lvay-coach-stats' ) ) . '">← All teams</a> · <a href="' . esc_url( lvay_cs_link( $d['sp'], $d['tm'] ) ) . '" target="_blank">Open this team\'s form</a></p></div>';
		return;
	}
	echo '<table class="widefat striped"><thead><tr><th>Team</th><th>Sport</th><th>Players</th><th>Stats source</th><th>Sent by</th><th>Last saved</th></tr></thead><tbody>';
	$srcl = array( '' => 'Entered here', 'maxpreps' => 'MaxPreps is accurate', 'maxpreps_old' => 'MaxPreps out of date; entered here', 'other' => 'Somewhere else' );
	if ( ! $idx ) echo '<tr><td colspan="6">No stats yet.</td></tr>';
	foreach ( $idx as $o => $e ) echo '<tr><td><a href="' . esc_url( admin_url( 'admin.php?page=lvay-coach-stats&view=' . rawurlencode( $o ) ) ) . '">' . esc_html( $e['tm'] ) . '</a></td><td>' . esc_html( $sports[ $e['sp'] ] ?? $e['sp'] ) . '</td><td>' . (int) $e['players'] . '</td><td>' . esc_html( ( empty( $e['src'] ) && empty( $e['players'] ) && ! empty( $e['files'] ) ) ? 'Photo only' : ( $srcl[ $e['src'] ?? '' ] ?? '' ) ) . ( ! empty( $e['src_url'] ) ? ' · <a href="' . esc_url( $e['src_url'] ) . '" target="_blank">link</a>' : '' ) . ( ! empty( $e['files'] ) ? ' · ' . (int) $e['files'] . ' photo(s)' : '' ) . '</td><td>' . esc_html( $e['by'] ) . '</td><td>' . esc_html( wp_date( 'M j g:i a', (int) $e['updated'] ) ) . '</td></tr>';
	echo '</tbody></table></div>';
}

/* keep the form page out of search engines */
add_action( 'wp_head', function () { if ( is_page( 'coach-stats' ) ) echo '<meta name="robots" content="noindex,nofollow">' . "\n"; }, 1 );

/* never cache the form page (each team's saved stats must be fresh) */
add_action( 'template_redirect', function () { if ( is_page( 'coach-stats' ) ) { nocache_headers(); header( 'Cache-Control: no-store, no-cache, must-revalidate, max-age=0' ); if ( ! defined( 'DONOTCACHEPAGE' ) ) define( 'DONOTCACHEPAGE', true ); } }, 1 );

/* staff: clear one team's saved stats */
add_action( 'wp_ajax_lvay_cs_clear', function () {
	if ( ! current_user_can( 'manage_options' ) ) wp_send_json_error( 'no' );
	$opt = sanitize_text_field( wp_unslash( $_POST['opt'] ?? '' ) );
	if ( strpos( $opt, 'lvay_cs_' ) !== 0 ) wp_send_json_error( 'bad' );
	delete_option( $opt );
	$idx = get_option( 'lvay_cs_index', array() ); unset( $idx[ $opt ] ); update_option( 'lvay_cs_index', $idx, false );
	wp_send_json_success();
} );

/* ---------- Coach texting page for Mark (staff only): /coach-texts/  [lvay_coach_texts] (Nov 22, 2026) ---------- */
function lvay_cs_last_name( $n ) {
	$p = preg_split( '/\s+/', trim( $n ) );
	while ( count( $p ) > 1 && preg_match( '/^(Jr\.?|Sr\.?|II|III|IV),?$/i', end( $p ) ) ) array_pop( $p );
	$l = end( $p );
	return ( strtoupper( $l ) === $l ) ? ucfirst( strtolower( $l ) ) : $l;
}
function lvay_cs_text_for( $c ) {
	$teams = (array) $c[2];
	$schools = array_values( array_unique( array_map( function ( $t ) { return $t[1]; }, $teams ) ) );
	sort( $schools );
	$gs = array_unique( array_map( function ( $t ) { return $t[0]; }, $teams ) );
	$sport = ( count( $gs ) > 1 ) ? 'boys and girls soccer' : ( in_array( 'b', $gs, true ) ? 'boys soccer' : 'girls soccer' );
	$msg = 'Hi Coach ' . lvay_cs_last_name( $c[0] ) . ", this is Mark Miller with Louisiana VS All Y'all (LVAY). We're putting together player stat leaders for Louisiana high school " . $sport . ' this season and would love to include ' . implode( ' and ', $schools ) . '. ';
	if ( count( $teams ) === 1 ) {
		$t = $teams[0];
		$msg .= "Here's your team's private link to enter your players' stats game by game: " . lvay_cs_link( $t[0] === 'b' ? 'boys_soccer' : 'girls_soccer', $t[1] );
	} else {
		usort( $teams, function ( $a, $b ) { return strcmp( $a[0] . $a[1], $b[0] . $b[1] ); } );
		$msg .= "Here are your teams' private links to enter your players' stats game by game:";
		foreach ( $teams as $t ) $msg .= "\n" . ( $t[0] === 'b' ? 'Boys' : 'Girls' ) . ( count( $schools ) > 1 ? ' (' . $t[1] . ')' : '' ) . ': ' . lvay_cs_link( $t[0] === 'b' ? 'boys_soccer' : 'girls_soccer', $t[1] );
	}
	return $msg . ( ! empty( $c[3] ) ? "\n\nYou already have a free LVAY account. When the stats form asks for your LVAY display name, use " . $c[3] . "." : "\n\nFirst, sign up for a free LVAY account (takes a minute): https://louisianavsallyall.com/my-account/?register=1 - the stats form asks for your display name." ) . "\n\nThen pick a game from the dropdown, add your players' goals, assists and keeper stats, and hit save. Your roster saves after the first game, games with stats turn green, and your season totals add up automatically. If MaxPreps already has your stats right, just check that box, or upload a photo of your stats instead.\n\nI would greatly appreciate any feedback, POSITIVE or NEGATIVE!! If there's something you would like to see on the website, or a different way of seeing it, let me know! This is my personal cell phone, or you can email me at markmiller36@gmail.com\n\nThanks, and good luck this season!";
}
add_action( 'wp_ajax_lvay_cs_contacts_set', function () {
	if ( ! current_user_can( 'manage_options' ) ) wp_send_json_error( 'no' );
	$c = json_decode( wp_unslash( $_POST['data'] ?? '[]' ), true );
	if ( ! is_array( $c ) || ! $c ) wp_send_json_error( 'bad' );
	update_option( 'lvay_cs_contacts', $c, false );
	wp_send_json_success( count( $c ) );
} );
add_action( 'wp_ajax_lvay_cs_sent', function () {
	if ( ! current_user_can( 'manage_options' ) ) wp_send_json_error( 'no' );
	$id = sanitize_text_field( wp_unslash( $_POST['id'] ?? '' ) );
	$on = ! empty( $_POST['on'] );
	$s = get_option( 'lvay_cs_sent', array() );
	if ( $on ) $s[ $id ] = time(); else unset( $s[ $id ] );
	update_option( 'lvay_cs_sent', $s, false );
	wp_send_json_success( count( $s ) );
} );
add_shortcode( 'lvay_coach_texts', function () {
	if ( ! current_user_can( 'manage_options' ) ) return '<p style="font:18px Arial;padding:20px">Staff only. Please log in.</p>';
	$all = (array) get_option( 'lvay_cs_contacts', array() );
	$sent = (array) get_option( 'lvay_cs_sent', array() );
	$idx = (array) get_option( 'lvay_cs_index', array() );
	$in = array(); foreach ( $idx as $e ) $in[ ( $e['sp'] === 'boys_soccer' ? 'b' : 'g' ) . '|' . strtolower( $e['tm'] ) ] = 1;
	usort( $all, function ( $a, $b ) { return strcmp( $a[2][0][1] . $a[0], $b[2][0][1] . $b[0] ); } );
	$n = 0; $done = 0; $cards = '';
	foreach ( $all as $c ) {
		$id = md5( $c[0] . '|' . $c[1] );
		$msg = lvay_cs_text_for( $c );
		$ph = '+1' . preg_replace( '/\D/', '', $c[1] );
		$is = isset( $sent[ $id ] ); $n++; if ( $is ) $done++;
		$teams = array(); $got = false;
		foreach ( $c[2] as $t ) { $teams[] = ( $t[0] === 'b' ? 'Boys' : 'Girls' ) . ' · ' . $t[1]; if ( isset( $in[ $t[0] . '|' . strtolower( $t[1] ) ] ) ) $got = true; }
		$cards .= '<div class="lvct-c' . ( $is ? ' is-sent' : '' ) . '" data-id="' . esc_attr( $id ) . '" data-q="' . esc_attr( strtolower( $c[0] . ' ' . implode( ' ', $teams ) ) ) . '"><div class="lvct-t"><b>' . esc_html( $c[0] ) . '</b><small>' . esc_html( implode( ' / ', $teams ) ) . ' · ' . esc_html( preg_replace( '/(\d{3})(\d{3})(\d{4})/', '$1-$2-$3', $c[1] ) ) . '</small>' . ( $got ? '<span class="lvct-in">Stats in ✓</span>' : '' ) . '</div><a class="lvct-go" href="sms:' . esc_attr( $ph ) . '&amp;body=' . esc_attr( rawurlencode( $msg ) ) . '">Text</a><button type="button" class="lvct-mk">' . ( $is ? 'Sent ✓' : 'Mark sent' ) . '</button></div>';
	}
	ob_start(); ?>
<style>
.lvct{max-width:760px;margin:0 auto 40px;font-family:Arial,sans-serif}
.lvct h1{font-family:"Alfa Slab One",serif!important;color:#008584;font-size:30px;margin:4px 0}
.lvct .top{position:sticky;top:0;z-index:5;background:#fff;padding:8px 0;border-bottom:2px solid #008584;margin-bottom:10px}
.lvct .top input{width:100%;box-sizing:border-box;font-size:17px;padding:10px;border:1px solid #bbb;border-radius:8px}
.lvct .cnt{font:20px Teko,Arial,sans-serif;margin:6px 0 0}
.lvct label{font-size:15px;margin-left:12px;display:inline-flex;align-items:center;gap:5px;font-family:Arial,sans-serif}.lvct .top label input{width:auto!important;margin:0;padding:0}
.lvct-c{display:flex;align-items:center;gap:10px;padding:12px;border:1px solid #d9dddd;border-radius:10px;margin:0 0 8px;background:#fff}
.lvct-c.is-sent{background:#f1f1f1;opacity:.7}
.lvct-t{flex:1;min-width:0}.lvct-t b{display:block;font-size:17px}.lvct-t small{display:block;color:#555;font-size:14px;margin-top:2px}
.lvct-in{display:inline-block;margin-top:4px;font-size:12px;font-weight:700;color:#0a7a3b}
.lvct-go{background:#008584;color:#fff!important;text-decoration:none!important;font:600 20px Teko,Arial,sans-serif;padding:10px 16px 7px;border-radius:8px}
.lvct-mk{background:#fff;border:2px solid #008584;color:#008584;font:500 16px Teko,Arial,sans-serif;padding:8px 10px 5px;border-radius:8px;cursor:pointer;white-space:nowrap}
.lvct-c.is-sent .lvct-mk{background:#0a7a3b;border-color:#0a7a3b;color:#fff}
.lvct.hide-sent .lvct-c.is-sent{display:none}
</style>
<div class="lvct" id="lvct">
	<h1>Text the Coaches</h1>
	<div class="top"><input type="search" id="lvct-q" placeholder="Search coach or school…"><div class="cnt"><span id="lvct-n"><?php echo (int) $done; ?></span> of <?php echo (int) $n; ?> sent <label><input type="checkbox" id="lvct-h"> Hide sent</label></div></div>
	<p style="font-size:14px;color:#555;margin:0 0 10px">Tap <b>Text</b> to open Messages with the number and the coach's personal message filled in, then hit send. It marks itself sent when you tap Text; tap the button to undo.</p>
	<div id="lvct-list"><?php echo $cards; // already escaped ?></div>
</div>
<script>
(function(){var A=<?php echo wp_json_encode( admin_url( 'admin-ajax.php' ) ); ?>,R=document.getElementById('lvct'),N=document.getElementById('lvct-n');
function mark(c,on){c.classList.toggle('is-sent',on);c.querySelector('.lvct-mk').textContent=on?'Sent ✓':'Mark sent';N.textContent=R.querySelectorAll('.lvct-c.is-sent').length;var f=new FormData();f.append('action','lvay_cs_sent');f.append('id',c.dataset.id);if(on)f.append('on','1');fetch(A,{method:'POST',body:f,credentials:'same-origin'});}
R.addEventListener('click',function(e){var c=e.target.closest('.lvct-c');if(!c)return;if(e.target.closest('.lvct-go')){if(!c.classList.contains('is-sent'))mark(c,true);}else if(e.target.closest('.lvct-mk')){mark(c,!c.classList.contains('is-sent'));}});
document.getElementById('lvct-q').addEventListener('input',function(){var q=this.value.toLowerCase().trim();R.querySelectorAll('.lvct-c').forEach(function(c){c.style.display=!q||c.dataset.q.indexOf(q)>-1?'':'none';});});
document.getElementById('lvct-h').addEventListener('change',function(){R.classList.toggle('hide-sent',this.checked);});
})();
</script>
	<?php return ob_get_clean();
} );
add_action( 'template_redirect', function () { if ( is_page( 'coach-texts' ) ) { nocache_headers(); header( 'Cache-Control: no-store, no-cache, must-revalidate, max-age=0' ); if ( ! defined( 'DONOTCACHEPAGE' ) ) define( 'DONOTCACHEPAGE', true ); } }, 1 );
add_action( 'wp_head', function () { if ( is_page( 'coach-texts' ) ) echo '<meta name="robots" content="noindex,nofollow">' . "\n"; }, 1 );

/* keep coach pages out of Google: robots header, sitemaps, site search (Nov 22, 2026) */
function lvay_cs_hidden_ids() { $o = array(); foreach ( array( 'coach-stats', 'coach-texts' ) as $sl ) { $p = get_page_by_path( $sl, OBJECT, 'page' ); if ( $p ) $o[] = (int) $p->ID; } return $o; }
add_action( 'send_headers', function () { if ( is_page( array( 'coach-stats', 'coach-texts' ) ) ) header( 'X-Robots-Tag: noindex, nofollow, noarchive' ); } );
add_action( 'template_redirect', function () { if ( is_page( array( 'coach-stats', 'coach-texts' ) ) ) header( 'X-Robots-Tag: noindex, nofollow, noarchive' ); }, 2 );
add_filter( 'wp_sitemaps_posts_query_args', function ( $a, $type ) { if ( 'page' === $type ) $a['post__not_in'] = array_merge( (array) ( $a['post__not_in'] ?? array() ), lvay_cs_hidden_ids() ); return $a; }, 10, 2 );
add_filter( 'jetpack_sitemap_skip_post', function ( $skip, $post ) { return ( $post && in_array( (int) $post->ID, lvay_cs_hidden_ids(), true ) ) ? true : $skip; }, 10, 2 );
add_action( 'pre_get_posts', function ( $q ) { if ( ! is_admin() && $q->is_main_query() && $q->is_search() ) $q->set( 'post__not_in', array_merge( (array) $q->get( 'post__not_in' ), lvay_cs_hidden_ids() ) ); } );
add_filter( 'wp_robots', function ( $r ) { if ( is_page( array( 'coach-stats', 'coach-texts' ) ) ) { $r['noindex'] = true; $r['nofollow'] = true; } return $r; } );

/* ---------- Player Stats pages (leaders from coach entries) [lvay_player_stats sp="boys_soccer"] (Nov 22, 2026) ---------- */
function lvay_cs_players( $sp ) {
	$sch = lvay_cs_schools( $sp );
	$pm = array( 'G' => 'GK', 'GOALIE' => 'GK', 'KEEPER' => 'GK', 'GOALKEEPER' => 'GK', 'DEF' => 'D', 'DEFENDER' => 'D', 'MID' => 'M', 'MF' => 'M', 'MIDFIELDER' => 'M', 'FW' => 'F', 'FWD' => 'F', 'FORWARD' => 'F', 'ST' => 'F' );
	$out = array(); $teams = 0;
	foreach ( (array) get_option( 'lvay_cs_index', array() ) as $opt => $e ) {
		if ( ( $e['sp'] ?? '' ) !== $sp ) continue;
		$d = get_option( $opt, array() ); if ( ! $d ) continue;
		$games = array_filter( (array) ( $d['games'] ?? array() ) );
		$src = $games ? $games : ( ! empty( $d['rows'] ) ? array( 'season' => $d['rows'] ) : array() );
		if ( ! $src ) continue; $teams++;
		$T = array();
		foreach ( $src as $gk => $rows ) {
			foreach ( (array) $rows as $r ) {
				$k = strtolower( trim( $r['n'] ?? '' ) ); if ( $k === '' ) continue;
				if ( ! isset( $T[ $k ] ) ) $T[ $k ] = array( 'n' => trim( $r['n'] ), 'num' => '', 'gr' => '', 'pos' => '', 'gp' => 0, 'g' => 0, 'a' => 0, 'sv' => 0, 'ga' => 0, 'so' => 0, 'log' => array() );
				foreach ( array( 'num', 'gr' ) as $f ) if ( ( $r[ $f ] ?? '' ) !== '' ) $T[ $k ][ $f ] = $f === 'gr' ? lvay_cs_grade( $r[ $f ] ) : $r[ $f ];
				if ( ( $r['pos'] ?? '' ) !== '' ) { $p = strtoupper( trim( $r['pos'] ) ); $T[ $k ]['pos'] = $pm[ $p ] ?? $p; }
				$T[ $k ]['gp'] += ( $gk === 'season' ) ? (int) ( $r['gp'] ?? 0 ) : 1;
				foreach ( array( 'g', 'a', 'sv', 'ga', 'so' ) as $f ) $T[ $k ][ $f ] += ( $f === 'so' ? (float) ( $r[ $f ] ?? 0 ) : (int) ( $r[ $f ] ?? 0 ) );
				if ( $gk !== 'season' ) $T[ $k ]['log'][] = array( 'k' => (string) $gk, 'g' => (int) ( $r['g'] ?? 0 ), 'a' => (int) ( $r['a'] ?? 0 ), 'sv' => (int) ( $r['sv'] ?? 0 ), 'ga' => (int) ( $r['ga'] ?? 0 ), 'so' => (float) ( $r['so'] ?? 0 ) );
			}
		}
		$info = $sch[ $e['tm'] ] ?? array();
		$GM = array(); if ( $games ) foreach ( (array) lvay_cs_games_all( $sp, $e['tm'] ) as $g ) $GM[ $g['k'] ] = $g;
		foreach ( $T as $p ) { foreach ( $p['log'] as &$l ) { $x = explode( '|', $l['k'], 2 ); $gm = $GM[ $l['k'] ] ?? array(); $l['d'] = $x[0]; $l['o'] = $x[1] ?? ''; $l['ha'] = $gm['ha'] ?? ''; $l['r'] = $gm['r'] ?? ''; $l['s'] = $gm['s'] ?? ''; unset( $l['k'] ); } unset( $l ); usort( $p['log'], function ( $a, $b ) { return strcmp( $b['d'], $a['d'] ); } ); $p['tm'] = $e['tm']; $p['div'] = $info['div'] ?? ''; $p['dist'] = $info['dist'] ?? ''; $p['pts'] = 2 * $p['g'] + $p['a']; $out[] = $p; }
	}
	return array( 'players' => $out, 'teams' => $teams );
}
add_shortcode( 'lvay_player_stats', function ( $atts ) {
	$a = shortcode_atts( array( 'sp' => 'boys_soccer' ), $atts );
	$sp = in_array( $a['sp'], array( 'boys_soccer', 'girls_soccer' ), true ) ? $a['sp'] : 'boys_soccer';
	$D = lvay_cs_players( $sp );
	$label = $sp === 'boys_soccer' ? 'Boys Soccer' : 'Girls Soccer';
	ob_start(); ?>
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin><link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Montserrat:wght@500;600;700;800;900&display=swap">
<style>
.lvps{--tl:#008584;box-sizing:border-box;width:min(1360px,calc(100vw - 32px));position:relative;left:50%;transform:translateX(-50%);margin:0 0 40px;padding:34px 34px 26px;border-radius:14px;color:#fff;font-family:Montserrat,Arial,sans-serif;background:radial-gradient(1200px 500px at 85% -10%,rgba(0,133,132,.35),transparent 60%),radial-gradient(900px 400px at -10% 110%,rgba(0,133,132,.18),transparent 60%),repeating-linear-gradient(45deg,rgba(255,255,255,.018) 0 2px,transparent 2px 6px),#17191b;box-shadow:0 18px 40px rgba(0,0,0,.25);overflow:hidden}
.lvps .hd{display:flex;align-items:center;justify-content:flex-start;gap:22px;margin:0 0 22px}.lvps .hd .crest{order:-1}
.lvps h1{font-family:Montserrat,Arial,sans-serif!important;font-weight:900!important;font-size:54px;line-height:.98;letter-spacing:.01em;text-transform:uppercase;color:#fff!important;margin:0}
.lvps h1 em{font-style:normal;color:var(--tl)}
.lvps .tag{display:inline-block;margin-top:10px;font:700 13px Montserrat,Arial,sans-serif;letter-spacing:.12em;text-transform:uppercase;color:#cfd8d8}
.lvps .tag b{background:#b42318;color:#fff;padding:3px 8px;border-radius:4px;margin-right:8px;letter-spacing:.08em}
.lvps .crest{width:124px;height:140px;flex:0 0 124px;background:url('https://louisianavsallyall.com/wp-content/uploads/2026/11/lvay-soccer-crest-header.webp') center/contain no-repeat;filter:drop-shadow(0 6px 14px rgba(0,0,0,.45))}
.lvps .flt{display:grid;grid-template-columns:repeat(5,minmax(0,1fr)) auto;gap:10px;margin:0 0 18px;align-items:end}
.lvps .flt label{display:block;font:700 11px Montserrat,Arial,sans-serif;letter-spacing:.12em;text-transform:uppercase;color:#9aa5a6;margin:0 0 5px}
.lvps .flt select{width:100%;font:600 15px Montserrat,Arial,sans-serif;color:#fff;background:#222629;border:1px solid #3a3f43;border-radius:10px;padding:10px 12px;appearance:auto}
.lvps .flt select.on{border-color:var(--tl);box-shadow:0 0 0 1px var(--tl)}
.lvps .flt button{font:700 12px Montserrat,Arial,sans-serif;letter-spacing:.08em;text-transform:uppercase;padding:11px 14px;border:1px solid #3a3f43;background:transparent;color:#cfd8d8;border-radius:10px;cursor:pointer}
.lvps .vt{display:inline-flex;gap:4px;background:#222629;border:1px solid #3a3f43;border-radius:999px;padding:4px;margin:0 0 14px}.lvps .vt button{font:800 14px Montserrat,Arial,sans-serif;letter-spacing:.08em;text-transform:uppercase;border:0;background:transparent;color:#cfd8d8;padding:10px 24px;border-radius:999px;cursor:pointer}.lvps .vt button.on{background:#ffd23f;color:#17191b}.lvps .tgl{display:flex;flex-wrap:wrap;gap:10px;align-items:center}.lvps .vg a{font:800 14px Montserrat,Arial,sans-serif;letter-spacing:.08em;text-transform:uppercase;text-decoration:none;color:#cfd8d8!important;padding:10px 24px;border-radius:999px}.lvps .vg a.on{background:#008584;color:#fff!important}
.lvps .cnt{font:600 12px Montserrat,Arial,sans-serif;letter-spacing:.08em;text-transform:uppercase;color:#9aa5a6;margin:-6px 0 12px}
.lvps .tw{overflow-x:auto;scrollbar-color:#3a3f43 transparent}
.lvps table{width:100%;border-collapse:separate;border-spacing:0;min-width:1040px}
.lvps table,.lvps thead,.lvps tbody,.lvps tr,.lvps th,.lvps td{border:0!important;background-color:transparent}
.lvps thead th{background:#111314!important;color:#e9eeee;font:600 13px/1.15 Montserrat,Arial,sans-serif;letter-spacing:.05em;text-transform:uppercase;padding:14px 8px;text-align:center;cursor:pointer;user-select:none;vertical-align:middle}
.lvps thead th:hover{color:#fff;background:#1b1e20!important}
.lvps thead th:first-child{border-radius:10px 0 0 10px}.lvps thead th:last-child{border-radius:0 10px 10px 0}
.lvps thead th.l{text-align:left;padding-left:14px}
.lvps thead th .ar{display:inline-block;margin-left:4px;font-size:9px;opacity:.35}
.lvps thead th.on{color:#ffd23f}.lvps thead th.on .ar{opacity:1}
.lvps thead th .ls{display:none}
.lvps thead tr{position:relative}.lvps thead th.pt{position:relative}
.lvps thead th .nf{display:inline-flex;align-items:center;justify-content:center;width:14px;height:14px;border-radius:50%;border:1px solid currentColor;font:700 9px/1 Georgia,serif;font-style:italic;vertical-align:2px;margin-left:3px;opacity:.75}
.lvps thead th .tip{display:none;position:absolute;top:calc(100% + 6px);right:4px;z-index:5;white-space:nowrap;background:#ffd23f;color:#17191b;font:600 12px/1.5 Montserrat,Arial,sans-serif;letter-spacing:.02em;text-transform:none;padding:8px 12px;border-radius:8px;box-shadow:0 6px 16px rgba(0,0,0,.4);text-align:left;cursor:default}
.lvps thead th .tip::before{content:'';position:absolute;top:-5px;right:22px;border:5px solid transparent;border-top:0;border-bottom-color:#ffd23f}
.lvps thead th .tip b{font-weight:800}
.lvps thead th.pt:hover .tip{display:block}
.lvps tbody tr:first-child td{padding-top:20px}
.lvps td{padding:9px 8px;text-align:center;font:500 18px Montserrat,Arial,sans-serif;color:#f2f5f5;white-space:nowrap;border-bottom:1px solid rgba(255,255,255,.05)!important}
.lvps tbody tr:last-child td{border-bottom:0!important}
.lvps td.rk{width:46px;padding-left:16px;text-align:left;font-weight:600;color:#e9eeee;position:relative}
.lvps td.rk i{position:absolute;right:4px;top:50%;width:2px;height:18px;transform:translateY(-50%);border-radius:2px;background:transparent}
.lvps tr.t1 td.rk i{background:#3ddc5a}.lvps tr.t2 td.rk i{background:#2aa8ff}.lvps tr.t3 td.rk i{background:#ffc83d}
.lvps td.lg{width:52px;padding-left:8px;padding-right:0}
.lvps td.lg .c{display:flex;align-items:center;justify-content:center;width:42px;height:42px;border-radius:50%;background:#fff;box-shadow:0 2px 6px rgba(0,0,0,.35);margin:0 auto;overflow:hidden}
.lvps td.lg .c img{width:32px;height:32px;object-fit:contain;display:block}
.lvps td.lg .c span{font:800 12px Montserrat,Arial,sans-serif;color:#17191b}
.lvps td.pl{text-align:left;padding-left:12px}
.lvps td.pl b{display:block;font-weight:700;font-size:17px;letter-spacing:.02em;text-transform:uppercase;color:#fff}
.lvps td.pl b .pp{display:none}.lvps td.pl small{display:block;font:500 12px Montserrat,Arial,sans-serif;color:#9aa5a6;letter-spacing:.03em;text-transform:uppercase;margin-top:2px}
.lvps td.sk{color:#ffd23f;font-weight:700}
.lvps tbody tr:hover td{background:rgba(255,255,255,.04)}
.lvps tbody tr[data-i]{cursor:pointer}.lvps tbody tr[data-i]:hover td.pl b{color:#ffd23f}
.lvpm{position:fixed;inset:0;z-index:100000;display:flex;align-items:center;justify-content:center;padding:20px;background:rgba(6,8,9,.72);backdrop-filter:blur(3px);font-family:Montserrat,Arial,sans-serif}
.lvpm .bx{position:relative;width:min(760px,100%);max-height:calc(100vh - 40px);overflow:auto;border-radius:16px;color:#fff;background:radial-gradient(700px 300px at 90% -10%,rgba(0,133,132,.4),transparent 60%),#17191b;box-shadow:0 24px 60px rgba(0,0,0,.5);padding:26px 26px 22px}
.lvpm .x{position:absolute;top:12px;right:12px;width:36px;height:36px;border-radius:50%;border:0;background:rgba(255,255,255,.08);color:#fff;font:700 20px/36px Arial,sans-serif;cursor:pointer;padding:0}
.lvpm .x:hover{background:rgba(255,255,255,.16)}
.lvpm .top{display:flex;align-items:center;gap:18px;margin:0 0 18px;padding-right:36px}
.lvpm .c{flex:0 0 74px;width:74px;height:74px;border-radius:50%;background:#fff;display:flex;align-items:center;justify-content:center;box-shadow:0 4px 12px rgba(0,0,0,.4);overflow:hidden}
.lvpm .c img{width:56px;height:56px;object-fit:contain}.lvpm .c span{font:800 20px Montserrat,Arial,sans-serif;color:#17191b}
.lvpm h2{margin:0!important;font:900 30px/1.05 Montserrat,Arial,sans-serif!important;text-transform:uppercase;color:#fff!important;letter-spacing:.01em}
.lvpm .sc{margin-top:4px;font:600 14px Montserrat,Arial,sans-serif;color:#9fd9d8;text-transform:uppercase;letter-spacing:.04em}
.lvpm .chips{display:flex;flex-wrap:wrap;gap:8px;margin:0 0 18px}
.lvpm .chips div{background:#222629;border:1px solid #33393d;border-radius:10px;padding:8px 12px}
.lvpm .chips small{display:block;font:700 10px Montserrat,Arial,sans-serif;letter-spacing:.12em;text-transform:uppercase;color:#8d9899}
.lvpm .chips b{font:700 15px Montserrat,Arial,sans-serif;color:#fff}
.lvpm .tl{display:grid;grid-template-columns:repeat(auto-fit,minmax(100px,1fr));gap:10px;margin:0 0 22px}
.lvpm .tl div{background:#fff;border-radius:12px;padding:12px 10px;text-align:center}
.lvpm .tl b{display:block;font:900 30px/1 Montserrat,Arial,sans-serif;color:#111}
.lvpm .tl small{display:block;margin-top:6px;font:700 10px Montserrat,Arial,sans-serif;letter-spacing:.1em;text-transform:uppercase;color:#111}
.lvpm h3{margin:0 0 10px!important;font:800 14px Montserrat,Arial,sans-serif!important;letter-spacing:.14em;text-transform:uppercase;color:#ffd23f!important}
.lvpm table{width:100%;border-collapse:separate;border-spacing:0;margin:0}
.lvpm table,.lvpm tr,.lvpm th,.lvpm td{border:0!important;background-color:transparent}
.lvpm th{background:#111314!important;color:#cfd8d8;font:700 11px Montserrat,Arial,sans-serif;letter-spacing:.08em;text-transform:uppercase;padding:10px 6px;text-align:center}
.lvpm th:first-child{border-radius:8px 0 0 8px;text-align:left;padding-left:12px}.lvpm th:last-child{border-radius:0 8px 8px 0}
.lvpm th.l{text-align:left}
.lvpm td{padding:10px 6px;text-align:center;font:500 15px Montserrat,Arial,sans-serif;color:#f2f5f5;border-bottom:1px solid rgba(255,255,255,.06)!important;white-space:nowrap}
.lvpm td:first-child{text-align:left;padding-left:12px;color:#cfd8d8}
.lvpm td.o{text-align:left;white-space:normal;font-weight:600}
.lvpm td .r{display:inline-block;min-width:22px;padding:2px 6px;border-radius:5px;font:800 12px Montserrat,Arial,sans-serif;color:#fff;margin-right:6px}
.lvpm .r.W{background:#2e9e4f}.lvpm .r.L{background:#b42318}.lvpm .r.T{background:#6b7376}
.lvpm td.hl{color:#ffd23f;font-weight:800}
.lvpm .none{color:#9aa5a6;text-align:center;padding:18px}
@media(max-width:600px){.lvpm{padding:10px 8px;align-items:flex-start}.lvpm .bx{max-height:calc(100vh - 120px);max-height:calc(100dvh - 24px);border-radius:16px;padding:18px 14px calc(22px + env(safe-area-inset-bottom));-webkit-overflow-scrolling:touch}.lvpm h2{font-size:22px!important}.lvpm .c{flex-basis:56px;width:56px;height:56px}.lvpm .c img{width:42px;height:42px}.lvpm .tl{grid-template-columns:repeat(3,1fr)}.lvpm .tl b{font-size:24px}.lvpm td{font-size:13px;padding:9px 4px}.lvpm th{font-size:10px;padding:9px 4px}}
.lvps .none td{padding:30px;color:#9aa5a6;font-size:16px}
.lvps .ft{display:flex;flex-wrap:wrap;gap:8px 22px;justify-content:center;margin:22px 0 0;font:600 12px Montserrat,Arial,sans-serif;letter-spacing:.05em;text-transform:uppercase;color:#cfd8d8}
.lvps .ft span::before{content:'';display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:7px;vertical-align:-1px;background:var(--c)}
.lvps .ft .key{display:none}
.lvps .src{text-align:center;margin:14px 0 0;font:500 12px Montserrat,Arial,sans-serif;color:#7d8889}
@media(max-width:900px){.lvps .flt{grid-template-columns:repeat(2,minmax(0,1fr))}.lvps .flt button{grid-column:1/-1}}
@media(max-width:700px){.lvps{width:100vw;padding:22px 12px 18px;border-radius:0}.lvps h1{font-size:30px}.lvps .crest{width:72px;height:82px;flex-basis:72px}.lvps table{min-width:0}.lvps thead th{padding:12px 4px;font-size:11px}.lvps thead th .lf{display:none}.lvps thead th .ls{display:inline}.lvps td{font-size:18px;padding:9px 4px}.lvps td.pl b{font-size:15px;line-height:1.15;white-space:normal}.lvps td.pl small{font-size:11px;white-space:normal;line-height:1.25}.lvps td.pl{white-space:normal;min-width:150px;max-width:170px}.lvps thead th{padding:12px 3px}.lvps tbody td.st{font-size:22px;font-weight:600;min-width:54px}.lvps thead th[data-k=g],.lvps thead th[data-k=a],.lvps thead th[data-k=pts],.lvps thead th[data-k=sv],.lvps thead th[data-k=ga],.lvps thead th[data-k=so]{font-size:14px;min-width:54px}.lvps td.rk,.lvps thead th:nth-child(1){position:sticky;left:0;z-index:2;background:#17191b!important}.lvps td.pl,.lvps thead th:nth-child(3){position:sticky;left:28px;z-index:2;background:#17191b!important;box-shadow:6px 0 8px -6px rgba(0,0,0,.7)}.lvps thead th:nth-child(1),.lvps thead th:nth-child(3){background:#111314!important}.lvps .tw:after{content:none;display:block;text-align:right;font:600 11px Montserrat,Arial,sans-serif;letter-spacing:.06em;text-transform:uppercase;color:#9aa5a6;padding:6px 4px 0;position:sticky;left:0}.lvps td.pl b .pp{display:inline-block;margin-left:6px;padding:2px 5px 1px;border-radius:4px;background:#008584;color:#fff;font-size:10px;line-height:1.2;letter-spacing:.04em;vertical-align:2px}.lvps td.lg{width:36px;padding-left:2px}.lvps td.lg .c{width:30px;height:30px}.lvps td.lg .c img{width:22px;height:22px}.lvps td.rk{width:28px;padding-left:6px}.lvps .hide-sm{display:none}.lvps .ft .key{display:block;width:100%;text-align:center}.lvps .ft .key::before{display:none}}
</style>
<div class="lvps" id="lvps">
	<div class="hd"><div><h1><?php echo esc_html( $label ); ?><br><em>Statewide Leaders</em></h1><div class="tag">2026-27 · <?php echo (int) $D['teams']; ?> team<?php echo $D['teams'] === 1 ? '' : 's'; ?> reporting · <?php echo count( $D['players'] ); ?> players</div></div><div class="crest" aria-hidden="true"></div></div>
	<div class="flt" id="lvps-f">
		<div><label for="lvps-dv">Division</label><select id="lvps-dv"></select></div>
		<div><label for="lvps-ds">District</label><select id="lvps-ds"></select></div>
		<div><label for="lvps-tm">Team</label><select id="lvps-tm"></select></div>
		<div><label for="lvps-gr">Grade</label><select id="lvps-gr"></select></div>
		<div><label for="lvps-ps">Position</label><select id="lvps-ps"></select></div>
		<button type="button" id="lvps-x">Clear filters</button>
	</div>
	<div class="cnt" id="lvps-c"></div>
	<div class="tgl"><div class="vt vg"><a href="<?php echo esc_url( home_url( '/boys-soccer-leaders/' ) ); ?>" class="<?php echo $sp === 'boys_soccer' ? 'on' : ''; ?>">Boys</a><a href="<?php echo esc_url( home_url( '/girls-soccer-leaders/' ) ); ?>" class="<?php echo $sp === 'girls_soccer' ? 'on' : ''; ?>">Girls</a></div><div class="vt" id="lvps-v"><button type="button" class="on" data-v="sc">Scoring</button><button type="button" data-v="gk">Saves</button></div></div>
	<div class="tw"><table><thead><tr id="lvps-h"></tr></thead><tbody id="lvps-b"></tbody></table></div>
	<div class="ft"><span style="--c:#3ddc5a">1st</span><span style="--c:#2aa8ff">2nd</span><span style="--c:#ffc83d">3rd</span><span style="--c:transparent">Points: Goal = 2 · Assist = 1 · Tap any category to sort</span><span class="key">G goals · A assists · Pts points · SV saves · GA goals against · SO shutouts</span></div>
	<p class="src">louisianavsallyall.com · stats from coaches</p>
</div>
<script>
(function(){var P=<?php echo wp_json_encode( array_values( $D['players'] ) ); ?>,F={dv:'',ds:'',tm:'',gr:'',ps:''},SK='g',SD=-1,LOGOS={};
var PN={GK:'Goalkeeper',D:'Defender',M:'Midfielder',F:'Forward'};
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function ini(t){return String(t||'').replace(/[^A-Za-z ]/g,'').split(/\s+/).filter(Boolean).slice(0,2).map(function(w){return w[0];}).join('').toUpperCase();}
function rom(d){return String(d||'').replace(/^Division\s+/i,'');}
function dkey(p){return p.dist&&p.div?'DIV '+rom(p.div)+' - '+p.dist:'';}
function uniq(a){return a.filter(function(v,i){return v&&a.indexOf(v)===i;});}
function fill(){var dv=document.getElementById('lvps-dv'),ds=document.getElementById('lvps-ds'),gr=document.getElementById('lvps-gr'),ps=document.getElementById('lvps-ps');
dv.innerHTML='<option value="">All divisions</option>'+['Division I','Division II','Division III','Division IV'].map(function(d){return '<option value="'+d+'">'+d+'</option>';}).join('');
var dl=uniq(P.filter(function(p){return !F.dv||p.div===F.dv;}).map(dkey)).sort(function(x,y){var a=x.replace('DIV ','').split(' - '),b=y.replace('DIV ','').split(' - ');return ['I','II','III','IV'].indexOf(a[0])-['I','II','III','IV'].indexOf(b[0])||(+a[1])-(+b[1]);});
if(F.ds&&dl.indexOf(F.ds)<0)F.ds='';
ds.innerHTML='<option value="">All districts</option>'+dl.map(function(d){return '<option value="'+esc(d)+'">'+esc(d)+'</option>';}).join('');
var gl=uniq(P.map(function(p){return String(p.gr||'');})).sort(function(a,b){return (+a||99)-(+b||99);});
gr.innerHTML='<option value="">All grades</option>'+gl.map(function(g){return '<option value="'+esc(g)+'">'+(/^\d+$/.test(g)?g+'th grade':esc(g))+'</option>';}).join('');
var tl=uniq(P.filter(function(p){return (!F.dv||p.div===F.dv)&&(!F.ds||dkey(p)===F.ds);}).map(function(p){return p.tm;})).sort();if(F.tm&&tl.indexOf(F.tm)<0)F.tm='';var tms=document.getElementById('lvps-tm');tms.innerHTML='<option value="">All teams</option>'+tl.map(function(t){return '<option value="'+esc(t)+'">'+esc(t)+'</option>';}).join('');tms.value=F.tm;tms.classList.toggle('on',!!F.tm);
ps.innerHTML='<option value="">All positions</option>'+['GK','D','M','F'].map(function(k){return '<option value="'+k+'">'+PN[k]+'</option>';}).join('');
dv.value=F.dv;ds.value=F.ds;gr.value=F.gr;ps.value=F.ps;[dv,ds,gr,ps].forEach(function(s){s.classList.toggle('on',!!s.value);});}
var VIEW='sc',HD={rk:['Rank','#'],n:['Player','Player'],pos:['Position','Pos'],gr:['Grade','Gr'],g:['Goals','G'],a:['Assists','A'],pts:['Points','Pts'],sv:['Saves','SV'],ga:['Goals Against','GA'],so:['Shutouts','SO']};
function cols(){return VIEW==='gk'?['sv','ga','so']:['g','a','pts'];}
function th(k,cls){var on=SK===k;return '<th data-k="'+k+'" class="'+(cls||'')+(on?' on':'')+(k==='pts'?' pt':'')+'"'+(k==='pts'?' aria-label="Points: goals are worth 2 points, assists are worth 1 point"':'')+'><span class="lf">'+HD[k][0]+(k==='pts'?' <i class="nf">i</i>':'')+'</span><span class="ls">'+HD[k][1]+'</span>'+(k==='rk'?'':'<span class="ar">'+(on&&SD>0?'▲':'▼')+'</span>')+(k==='pts'?'<span class="tip">Goal = <b>2 points</b><br>Assist = <b>1 point</b></span>':'')+'</th>';}
function head(){return th('rk','l')+th('gr','hide-sm')+'<th class="hide-sm"></th>'+th('n','l')+(VIEW==='gk'?'':th('pos','hide-sm'))+cols().map(function(k){return th(k,'');}).join('');}
function inView(p){return VIEW==='gk'?(p.pos==='GK'||p.sv>0||p.so>0):(p.g>0||p.a>0);}
function draw(){document.getElementById('lvps-h').innerHTML=head();var L=P.filter(function(p){return inView(p)&&(!F.dv||p.div===F.dv)&&(!F.ds||dkey(p)===F.ds)&&(!F.tm||p.tm===F.tm)&&(!F.gr||String(p.gr)===F.gr)&&(!F.ps||p.pos===F.ps);}).slice();
var num=['g','a','pts','sv','ga','so','gr'].indexOf(SK)>-1;
L.sort(function(a,b){if(num){var x=parseFloat(a[SK])||0,y=parseFloat(b[SK])||0;return SD*(x-y)||(VIEW==='gk'?((b.sv-a.sv)||(b.so-a.so)):((b.g-a.g)||(b.a-a.a)))||a.n.localeCompare(b.n);}var s=String(SK==='pos'?(PN[a.pos]||a.pos||'~'):a[SK]||'~').localeCompare(String(SK==='pos'?(PN[b.pos]||b.pos||'~'):b[SK]||'~'));return (SD>0?1:-1)*s||(b.g-a.g);});
document.getElementById('lvps-c').textContent=L.length+(VIEW==='gk'?' goalkeeper':' player')+(L.length===1?'':'s')+(F.dv||F.ds||F.tm||F.gr||F.ps?' match your filters':'');
var B=document.getElementById('lvps-b');if(!L.length){B.innerHTML='<tr class="none"><td colspan="9">'+(P.length?(VIEW==='gk'?'No goalkeepers match those filters yet.':'No players match those filters.'):'No player stats yet.')+'</td></tr>';return;}
var medal=num&&SK!=='gr'&&SK!=='ga'&&SD<0;
B.innerHTML=L.map(function(p,i){var lg=LOGOS[p.tm]&&LOGOS[p.tm].logo;var r=i+1;var cl=medal?(r===1?'t1':r===2?'t2':r===3?'t3':''):'';
function td(k,v,x){return '<td class="'+(k===SK?'sk ':'')+(x||'')+'">'+v+'</td>';}
return '<tr class="'+cl+'" data-i="'+P.indexOf(p)+'"><td class="rk">'+r+'<i></i></td>'+td('gr',esc(p.gr),'hide-sm')+'<td class="lg hide-sm"><div class="c">'+(lg?'<img src="'+esc(lg)+'" alt="" loading="lazy">':'<span>'+esc(ini(p.tm))+'</span>')+'</div></td><td class="pl"><b>'+esc(p.n)+(p.pos&&VIEW!=='gk'?'<span class="pp">'+esc(p.pos)+'</span>':'')+'</b><small>'+esc(p.tm)+(p.num?' · #'+esc(p.num):'')+(dkey(p)?' · '+esc(dkey(p)):'')+'</small></td>'+(VIEW==='gk'?'':td('pos',esc(p.pos),'hide-sm'))+cols().map(function(k){return td(k,p[k]||0,'st');}).join('')+'</tr>';}).join('');}
document.getElementById('lvps-v').addEventListener('click',function(e){var b=e.target.closest('button[data-v]');if(!b)return;VIEW=b.getAttribute('data-v');SK=VIEW==='gk'?'sv':'g';SD=-1;[].forEach.call(this.querySelectorAll('button'),function(x){x.classList.toggle('on',x===b);});draw();});
function setF(){F.dv=document.getElementById('lvps-dv').value;var nds=document.getElementById('lvps-ds').value;F.ds=nds;F.tm=document.getElementById('lvps-tm').value;F.gr=document.getElementById('lvps-gr').value;F.ps=document.getElementById('lvps-ps').value;fill();draw();}
document.getElementById('lvps-f').addEventListener('change',setF);
var MO=['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
function fd(d){var m=/^(\d{4})-(\d{2})-(\d{2})$/.exec(d||'');return m?MO[+m[2]-1]+' '+(+m[3]):esc(d);}
function grd(g){return /^\d+$/.test(String(g))?g+'th':esc(g||'–');}
function shut(){var m=document.querySelector('.lvpm');if(m)m.remove();document.documentElement.style.overflow='';}
function openP(p){shut();var lg=LOGOS[p.tm]&&LOGOS[p.tm].logo,gk=p.pos==='GK'||p.sv||p.ga||p.so;
var t=[['Goals',p.g],['Assists',p.a],['Points',p.pts]];if(gk)t=t.concat([['Saves',p.sv],['Goals Against',p.ga],['Shutouts',p.so]]);
var ch=[['Grade',grd(p.gr)],['Position',PN[p.pos]||p.pos||'–'],['Jersey',p.num?'#'+esc(p.num):'–'],['Division',esc(p.div||'–')]];if(dkey(p))ch.push(['District',esc(dkey(p))]);
var L=p.log||[],cols=[['g','G'],['a','A']];if(gk)cols=cols.concat([['sv','SV'],['ga','GA'],['so','SO']]);
var rows=L.length?L.map(function(l){return '<tr><td>'+fd(l.d)+'</td><td class="o">'+(l.ha==='A'?'@ ':'vs ')+esc(l.o)+'</td><td>'+(l.r?'<span class="r '+esc(l.r)+'">'+esc(l.r)+'</span>':'')+esc(l.s||'')+'</td>'+cols.map(function(k){var v=l[k[0]]||0;return '<td class="'+(v&&k[0]!=='ga'?'hl':'')+'">'+v+'</td>';}).join('')+'</tr>';}).join(''):'<tr><td colspan="9" class="none">No game-by-game stats yet.</td></tr>';
var m=document.createElement('div');m.className='lvpm';m.setAttribute('role','dialog');m.setAttribute('aria-modal','true');
m.innerHTML='<div class="bx"><button type="button" class="x" aria-label="Close">×</button><div class="top"><div class="c">'+(lg?'<img src="'+esc(lg)+'" alt="">':'<span>'+esc(ini(p.tm))+'</span>')+'</div><div><h2>'+esc(p.n)+'</h2><div class="sc">'+esc(p.tm)+'</div></div></div><div class="chips">'+ch.map(function(c){return '<div><small>'+c[0]+'</small><b>'+c[1]+'</b></div>';}).join('')+'</div><div class="tl">'+t.map(function(x){return '<div><b>'+(x[1]||0)+'</b><small>'+x[0]+'</small></div>';}).join('')+'</div><h3>Game by Game</h3><table><thead><tr><th>Date</th><th class="l">Opponent</th><th>Result</th>'+cols.map(function(k){return '<th>'+k[1]+'</th>';}).join('')+'</tr></thead><tbody>'+rows+'</tbody></table></div>';
m.addEventListener('click',function(e){if(e.target===m||e.target.closest('.x'))shut();});document.body.appendChild(m);document.documentElement.style.overflow='hidden';}
document.getElementById('lvps-b').addEventListener('click',function(e){var tr=e.target.closest('tr[data-i]');if(tr)openP(P[+tr.getAttribute('data-i')]);});
document.addEventListener('keydown',function(e){if(e.key==='Escape')shut();});
document.getElementById('lvps-dv').addEventListener('change',function(){document.getElementById('lvps-ds').value='';});
document.getElementById('lvps-x').addEventListener('click',function(){F={dv:'',ds:'',tm:'',gr:'',ps:''};fill();draw();});
document.querySelector('#lvps thead').addEventListener('click',function(e){var th=e.target.closest('th[data-k]');if(!th)return;var k=th.getAttribute('data-k');if(k==='rk'){SK=cols()[0];SD=-1;draw();return;}if(SK===k)SD=-SD;else{SK=k;SD=(k==='n'||k==='pos')?1:-1;}draw();});
fill();draw();fetch('/wp-content/uploads/2026/09/bayou-power-board-logo-urls-2026.json?h='+Math.floor(Date.now()/36e5)).then(function(r){return r.ok?r.json():{};}).then(function(j){LOGOS=(j&&j.logos)||j||{};draw();}).catch(function(){});
})();
</script>
	<?php return ob_get_clean();
} );
add_action( 'template_redirect', function () { if ( is_page( array( 'boys-soccer-leaders', 'girls-soccer-leaders' ) ) ) { nocache_headers(); } }, 1 ); /* live Nov 23, 2026 — always fresh as coaches add stats */

/* ---------- coach stats form: compact phone layout (little boxes) ---------- */
add_action( 'wp_footer', function () {
	if ( ! is_page( 'coach-stats' ) ) return; ?>
<style id="lvcs-mob">
.lvcs .note-s,.lvcs .lgd{display:none}
.lvcs.nsg #lvcs-b,.lvcs.nsg #lvcs-add,.lvcs.nsg .lgd{opacity:.35;pointer-events:none}
@media(max-width:600px){
.lvcs .note{display:none!important}
.lvcs .note-s{display:block;font:16px/1.4 Arial,sans-serif;background:#eef7f7;border-left:5px solid #008584;padding:10px 12px;margin:0 0 14px;color:#222}
.lvcs .lgd{display:none!important}
.lvcs .lgd b{color:#111}
.lvcs table:has(#lvcs-b) thead{display:none!important}
.lvcs table:has(#lvcs-b),.lvcs #lvcs-b{display:block!important;width:100%!important;min-width:0!important}
.lvcs #lvcs-b tr{display:grid!important;grid-template-columns:repeat(12,minmax(0,1fr))!important;gap:6px 6px!important;position:relative!important;padding:10px 30px 10px 8px!important;margin:0 0 10px!important;border:1px solid #d5dada!important;border-radius:12px!important;background:#fff!important;box-shadow:0 1px 3px rgba(0,0,0,.06)!important}
.lvcs #lvcs-b td{display:block!important;padding:0!important;margin:0!important;border:0!important;background:none!important;min-width:0!important;width:auto!important}
.lvcs #lvcs-b td::before{content:attr(data-s)!important;display:flex!important;align-items:flex-end!important;justify-content:center!important;font:700 9px/1.1 Arial,sans-serif!important;letter-spacing:0!important;color:#555!important;text-align:center!important;margin:0 0 3px!important;text-transform:uppercase!important;height:20px!important;white-space:normal!important;overflow:visible!important}
.lvcs #lvcs-b td.pl::before,.lvcs #lvcs-b td[data-l="Position"]::before,.lvcs #lvcs-b td[data-l="Grade"]::before{content:none!important;display:none!important}
.lvcs #lvcs-b td.pl{grid-column:1/6!important;grid-row:1!important}
.lvcs #lvcs-b td[data-l="Position"]{grid-column:6/10!important;grid-row:1!important}
.lvcs #lvcs-b td[data-l="Jersey #"]{grid-column:1/3!important;grid-row:2!important}
.lvcs #lvcs-b td[data-l="Grade"]{grid-column:10/13!important;grid-row:1!important}
.lvcs #lvcs-b td[data-l="Goals"]{grid-column:3/5!important;grid-row:2!important}
.lvcs #lvcs-b td[data-l="Assists"]{grid-column:5/7!important;grid-row:2!important}
.lvcs #lvcs-b td[data-l="Saves"]{grid-column:7/9!important;grid-row:2!important}
.lvcs #lvcs-b td[data-l="Goals Against"]{grid-column:9/11!important;grid-row:2!important}
.lvcs #lvcs-b td[data-l="Shutouts"]{grid-column:11/13!important;grid-row:2!important}
.lvcs #lvcs-b td.xx{position:absolute!important;top:10px!important;right:2px!important}
.lvcs #lvcs-b td.xx .x{width:26px;height:38px;padding:0;font-size:18px;line-height:38px;background:none;border:0;color:#b42318}
.lvcs #lvcs-b input,.lvcs #lvcs-b select{box-sizing:border-box!important;width:100%!important;height:38px!important;min-width:0!important;margin:0!important;font:17px Arial,sans-serif!important;border:1px solid #b9c0c0!important;border-radius:7px!important;background:#fff!important}
.lvcs #lvcs-b td:not(.pl) input{padding:0!important;text-align:center!important}
.lvcs #lvcs-b td.pl input{padding:0 5px!important;font-weight:600!important;font-size:15px!important}
.lvcs #lvcs-b select{padding:0 2px!important;font-size:14px!important}
.lvcs #lvcs-b input[data-f=gr]::placeholder{font-size:15px}
.lvcs #lvcs-b td.pl input::-webkit-calendar-picker-indicator{display:none!important;width:0!important}
.lvcs #lvcs-b td[data-l="Goals"] input,.lvcs #lvcs-b td[data-l="Assists"] input{border-color:#008584!important;border-width:2px!important}
.lvcs #lvcs-b tr:not(.gk) td[data-l="Saves"] input,.lvcs #lvcs-b tr:not(.gk) td[data-l="Goals Against"] input,.lvcs #lvcs-b tr:not(.gk) td[data-l="Shutouts"] input{background:#f4f6f6!important;border-color:#dde2e2!important}
}
</style>
<script>
(function(){var S={'Jersey #':'Jersey #','Grade':'Grade','Goals':'Goals','Assists':'Assists','Saves':'Saves','Goals Against':'Goals Against','Shutouts':'Shutouts'};
function en(tr){if(!tr||tr.nodeType!==1)return;[].forEach.call(tr.querySelectorAll('td[data-l]'),function(td){var k=td.getAttribute('data-l');if(S[k])td.setAttribute('data-s',S[k]);});var gi=tr.querySelector('input[data-f=gr]');if(gi&&!gi.placeholder)gi.placeholder='Grade';var p=tr.querySelector('select[data-f=pos]');function gk(){tr.classList.toggle('gk',!!p&&p.value==='GK');}if(p&&!p.dataset.mob){p.dataset.mob=1;p.addEventListener('change',gk);}gk();}
function go(){var b=document.getElementById('lvcs-b');if(!b)return;[].forEach.call(b.rows,en);new MutationObserver(function(m){m.forEach(function(x){[].forEach.call(x.addedNodes,en);});}).observe(b,{childList:true});
var t=b.closest('table');if(t&&!document.querySelector('.lvcs .lgd')){var l=document.createElement('div');l.className='lgd';l.innerHTML='<b>#</b> jersey · <b>G</b> goals · <b>A</b> assists · <b>SV</b> saves · <b>GA</b> goals against · <b>SO</b> shutouts';(t.closest('.tw')||t).parentNode.insertBefore(l,t.closest('.tw')||t);}
var n=document.querySelector('.lvcs .note');if(n&&!document.querySelector('.lvcs .note-s')){var s=document.createElement('div');s.className='note-s';s.innerHTML='Coach, thanks for helping! Pick a game, fill in the little boxes for each player, and hit <b>Save stats</b>. Leave a box blank if it doesn\'t apply.';n.parentNode.insertBefore(s,n);}}
if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',go);else go();})();
</script>
<?php }, 99 );

/* ---------- coach stats form: remember display name per coach ---------- */
add_action( 'wp_footer', function () {
	if ( ! is_page( 'coach-stats' ) ) return; ?>
<script>
(function(){var by=document.getElementById('lvcs-by'),dn=document.getElementById('lvcs-dn');if(!by||!dn)return;var M={};try{M=JSON.parse(dn.getAttribute('data-dns')||'{}')||{};}catch(e){}
function f(){var v=M[(by.value||'').trim().toLowerCase()];if(v&&!dn.value.trim())dn.value=v;}by.addEventListener('change',f);by.addEventListener('input',f);f();})();
</script>
<?php }, 100 );
/* ---------- coach stats feed for the scrape report email ---------- */
add_action( 'rest_api_init', function () {
	register_rest_route( 'lvay/v1', '/coach-stats', array(
		'methods' => 'GET',
		'permission_callback' => function ( $r ) {
			if ( current_user_can( 'manage_options' ) ) return true;
			$k = (string) get_option( 'lvay_stats_key', '' ); $h = (string) $r->get_header( 'x_lvay_key' );
			return $k !== '' && $h !== '' && hash_equals( $k, $h );
		},
		'callback' => function () {
			$out = array(); $day = time() - DAY_IN_SECONDS;
			foreach ( (array) get_option( 'lvay_cs_index', array() ) as $opt => $e ) {
				$d = get_option( $opt, array() ); if ( ! $d ) continue;
				$sp = $d['sp'] ?? ( $e['sp'] ?? '' ); $tm = $d['tm'] ?? ( $e['tm'] ?? '' );
				$games = array_filter( (array) ( $d['games'] ?? array() ) );
				$names = array(); $g = 0; $a = 0;
				foreach ( $games as $rows ) foreach ( (array) $rows as $r ) { $k = strtolower( trim( $r['n'] ?? '' ) ); if ( $k === '' ) continue; $names[ $k ] = 1; $g += (int) ( $r['g'] ?? 0 ); $a += (int) ( $r['a'] ?? 0 ); }
				foreach ( (array) ( $d['rows'] ?? array() ) as $r ) { $k = strtolower( trim( $r['n'] ?? '' ) ); if ( $k !== '' ) $names[ $k ] = 1; }
				$played = 0; foreach ( (array) lvay_cs_games( $sp, $tm ) as $x ) $played++;
				$by = (string) ( $d['by'] ?? '' ); $roles = (array) ( $d['roles'] ?? array() );
				$role = $roles[ strtolower( $by ) ] ?? ( $d['role'] ?? '' );
				$out[] = array(
					'sport' => $sp === 'girls_soccer' ? 'Girls Soccer' : 'Boys Soccer', 'school' => $tm,
					'coach' => $by, 'role' => $role === 'HC' ? 'Head Coach' : ( $role === 'Asst' ? 'Assistant' : '' ),
					'games_with_stats' => count( $games ), 'games_played' => $played, 'players' => count( $names ),
					'goals' => $g, 'assists' => $a, 'maxpreps' => ( $d['src'] ?? '' ) === 'maxpreps', 'photos' => count( (array) ( $d['files'] ?? array() ) ),
					'saves' => (int) ( $d['saves'] ?? 0 ), 'updated' => (int) ( $d['updated'] ?? 0 ), 'display_name' => (string) ( $d['dn'] ?? '' ), 'account' => ! empty( $d['dn_uid'] ),
					'updated_ct' => ! empty( $d['updated'] ) ? wp_date( 'M j g:i a', (int) $d['updated'], new DateTimeZone( 'America/Chicago' ) ) : '',
					'new_24h' => (int) ( $d['updated'] ?? 0 ) >= $day,
				);
			}
			usort( $out, function ( $x, $y ) { return $y['updated'] <=> $x['updated']; } );
			$t = array( 'teams' => count( $out ), 'boys' => 0, 'girls' => 0, 'updated_24h' => 0, 'players' => 0 );
			foreach ( $out as $o ) { $t[ $o['sport'] === 'Girls Soccer' ? 'girls' : 'boys' ]++; if ( $o['new_24h'] ) $t['updated_24h']++; $t['players'] += $o['players']; }
			$t['links_total'] = count( (array) get_option( 'lvay_cs_contacts', array() ) ) ?: null;
			return array( 'totals' => $t, 'teams' => $out, 'generated' => time() );
		},
	) );
} );

/* ---------- coach stats form: ADD ROSTER (Nov 23, 2026, Mark) ---------- */
add_action( 'wp_ajax_lvay_cs_roster', 'lvay_cs_roster_save' );
add_action( 'wp_ajax_nopriv_lvay_cs_roster', 'lvay_cs_roster_save' );
function lvay_cs_roster_save() {
	$sp = sanitize_key( $_POST['sp'] ?? '' ); $tm = sanitize_text_field( wp_unslash( $_POST['tm'] ?? '' ) ); $k = sanitize_text_field( wp_unslash( $_POST['k'] ?? '' ) );
	if ( ! lvay_cs_valid( $sp, $tm, $k ) ) wp_send_json_error( 'This link is not valid. Please use the link we texted you.' );
	$rk = 'lvay_cs_rr_' . md5( (string) ( $_SERVER['REMOTE_ADDR'] ?? '' ) ); $n = (int) get_transient( $rk );
	if ( $n >= 30 ) wp_send_json_error( 'Too many saves. Please wait a few minutes.' );
	set_transient( $rk, $n + 1, 10 * MINUTE_IN_SECONDS );
	$rows = json_decode( wp_unslash( (string) ( $_POST['rows'] ?? '[]' ) ), true ); if ( ! is_array( $rows ) ) $rows = array();
	$roster = array();
	foreach ( array_slice( $rows, 0, 80 ) as $r ) {
		if ( ! is_array( $r ) ) continue;
		$nm = mb_substr( trim( sanitize_text_field( (string) ( $r['n'] ?? '' ) ) ), 0, 60 ); if ( $nm === '' ) continue;
		$o = array( 'n' => $nm );
		$num = mb_substr( preg_replace( '/[^0-9A-Za-z]/', '', (string) ( $r['num'] ?? '' ) ), 0, 4 ); if ( $num !== '' ) $o['num'] = $num;
		$gr = lvay_cs_grade( sanitize_text_field( (string) ( $r['gr'] ?? '' ) ) ); if ( $gr !== '' ) $o['gr'] = $gr;
		$p = strtoupper( trim( (string) ( $r['pos'] ?? '' ) ) ); if ( in_array( $p, array( 'GK', 'D', 'M', 'F' ), true ) ) $o['pos'] = $p;
		$roster[ strtolower( $nm ) ] = $o;
	}
	$opt = lvay_cs_opt( $sp, $tm ); $cur = get_option( $opt, array() ); if ( ! is_array( $cur ) ) $cur = array();
	$cur['roster'] = $roster; $cur['sp'] = $sp; $cur['tm'] = $tm; $cur['roster_t'] = time();
	update_option( $opt, $cur, false );
	wp_send_json_success( array( 'roster' => array_values( $roster ) ) );
}
add_action( 'wp_footer', function () {
	if ( ! is_page( 'coach-stats' ) ) return; ?>
<style id="lvcs-rst-css">
#lvcs-rp{margin-top:12px}
#lvcs-rp .rh,#lvcs-rp .rr{display:grid;grid-template-columns:64px 1fr 72px 150px 30px;gap:6px;align-items:center;margin:0 0 6px}
#lvcs-rp .rh{font:700 12px Arial,sans-serif;text-transform:uppercase;letter-spacing:.04em;color:#555}
#lvcs-rp input,#lvcs-rp select{box-sizing:border-box;width:100%;min-width:0;height:40px;font:16px Arial,sans-serif;border:1px solid #b9c0c0;border-radius:7px;padding:0 8px;background:#fff}
#lvcs-rp .rr .x{border:0;background:none;color:#b42318;font-size:20px;cursor:pointer;padding:0}
#lvcs-rp .rb{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}
#lvcs-rp .rb button{font:800 15px Arial,sans-serif;text-transform:uppercase;border-radius:10px;padding:11px 16px;cursor:pointer;border:2px solid #008584;background:#fff;color:#008584}
#lvcs-rp .rb .sv{background:#008584;color:#fff}
#lvcs-rp .rm{font:700 14px Arial,sans-serif;margin:8px 0 0}
#lvcs-rp .rm.ok{color:#0a7a3b}#lvcs-rp .rm.bad{color:#b42318}
@media(max-width:600px){#lvcs-rp .rh{display:none}#lvcs-rp .rr{grid-template-columns:1fr 1fr 1.7fr 26px;padding:8px;border:1px solid #d5dada;border-radius:10px;background:#fff}#lvcs-rp .rr .pn{grid-column:1/4;grid-row:1}#lvcs-rp .rr .x{grid-column:4;grid-row:1}#lvcs-rp .rr .pj{grid-column:1;grid-row:2}#lvcs-rp .rr .pg{grid-column:2;grid-row:2}#lvcs-rp .rr .pp{grid-column:3;grid-row:2}}
</style>
<script>
(function(){var B=document.getElementById('lvcs-rbtn'),P=document.getElementById('lvcs-rp');if(!B||!P)return;
var Q=new URLSearchParams(location.search),AJ=<?php echo wp_json_encode( admin_url( 'admin-ajax.php' ) ); ?>;
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});}
function ro(){var R=(window.LVCS_RO&&window.LVCS_RO())||{};return Object.keys(R).map(function(k){return R[k];}).sort(function(a,b){return (parseInt(a.num,10)||999)-(parseInt(b.num,10)||999)||String(a.n).localeCompare(String(b.n));});}
function lbl(){var n=ro().length;B.textContent=n?'Edit roster ('+n+' players)':'Add roster';}
var POS=[['GK','Goalkeeper'],['D','Defender'],['M','Midfielder'],['F','Forward']];
function row(r){r=r||{};var d=document.createElement('div');d.className='rr';d.innerHTML='<input class="pj" data-f="num" placeholder="#" inputmode="numeric" value="'+esc(r.num)+'"><input class="pn" data-f="n" placeholder="Player Name" value="'+esc(r.n)+'"><input class="pg" data-f="gr" placeholder="Grade" inputmode="numeric" value="'+esc(r.gr)+'"><select class="pp" data-f="pos"><option value="">Position</option>'+POS.map(function(o){return '<option value="'+o[0]+'"'+(String(r.pos||'').toUpperCase()===o[0]?' selected':'')+'>'+o[1]+'</option>';}).join('')+'</select><button type="button" class="x" aria-label="Remove player">&times;</button>';return d;}
function open(){var L=ro();P.innerHTML='<div class="rh"><span>Jersey #</span><span>Player</span><span>Grade</span><span>Position</span><span></span></div><div class="rl"></div><div class="rb"><button type="button" class="ad">+ Add player</button><button type="button" class="sv">Save roster</button><button type="button" class="cl">Close</button></div><p class="rm" role="status"></p>';var rl=P.querySelector('.rl');(L.length?L:[{},{},{},{},{}]).forEach(function(r){rl.appendChild(row(r));});P.hidden=false;}
B.addEventListener('click',function(){if(P.hidden)open();else P.hidden=true;});
P.addEventListener('click',function(e){var t=e.target,rl=P.querySelector('.rl'),m=P.querySelector('.rm');
 if(t.closest('.x')){t.closest('.rr').remove();return;}
 if(t.closest('.ad')){var d=row();rl.appendChild(d);d.querySelector('.pj').focus();return;}
 if(t.closest('.cl')){P.hidden=true;return;}
 if(t.closest('.sv')){var sv=t.closest('.sv'),rows=[].map.call(rl.querySelectorAll('.rr'),function(d){var o={};[].forEach.call(d.querySelectorAll('[data-f]'),function(i){o[i.getAttribute('data-f')]=i.value.trim();});return o;}).filter(function(o){return o.n;});
  sv.disabled=true;sv.textContent='Saving…';var fd=new FormData();fd.append('action','lvay_cs_roster');fd.append('sp',Q.get('sp')||'');fd.append('tm',Q.get('tm')||'');fd.append('k',Q.get('k')||'');fd.append('rows',JSON.stringify(rows));
  fetch(AJ,{method:'POST',body:fd,credentials:'same-origin'}).then(function(r){return r.json();}).then(function(j){sv.disabled=false;sv.textContent='Save roster';if(j&&j.success){if(window.LVCS_SET)window.LVCS_SET(j.data.roster);lbl();m.className='rm ok';m.textContent='✅ Roster saved: '+j.data.roster.length+' players. Pick them from the Player box for each game.';}else{m.className='rm bad';m.textContent=(j&&j.data)||'Could not save. Try again.';}}).catch(function(){sv.disabled=false;sv.textContent='Save roster';m.className='rm bad';m.textContent='Could not save. Check your connection and try again.';});}
});
setTimeout(lbl,0);})();
</script>
<?php }, 101 );
/* ---------- Statewide Leaders box for the soccer home pages (#94 calls this) — Nov 23, 2026 ---------- */
function lvay_cs_leaders_box( $sp ) {
	if ( ! in_array( $sp, array( 'boys_soccer', 'girls_soccer' ), true ) || ! function_exists( 'lvay_cs_players' ) ) return '';
	$tk = 'lvay_cs_lb_' . $sp; $P = get_transient( $tk );
	if ( ! is_array( $P ) ) { $D = lvay_cs_players( $sp ); $P = array(); foreach ( (array) $D['players'] as $p ) { unset( $p['log'] ); $P[] = $p; } set_transient( $tk, $P, 10 * MINUTE_IN_SECONDS ); }
	if ( ! $P ) return '';
	$url = home_url( 'girls_soccer' === $sp ? '/girls-soccer-leaders/' : '/boys-soccer-leaders/' );
	$teams = count( array_unique( array_map( function ( $p ) { return $p['tm']; }, $P ) ) );
	$slug = function ( $n ) { return trim( preg_replace( '/[^a-z0-9]+/', '-', str_replace( '&', 'and', strtolower( $n ) ) ), '-' ); };
	$cats = array( 'g' => 'Goals', 'a' => 'Assists', 'pts' => 'Points', 'sv' => 'Saves' );
	$h = '<style>.lvlb{margin:26px 0 0;padding:0 0 16px;border-radius:14px;overflow:hidden;color:#fff;background:radial-gradient(1000px 420px at 90% -20%,rgba(0,133,132,.35),transparent 60%),repeating-linear-gradient(45deg,rgba(255,255,255,.018) 0 2px,transparent 2px 6px),#17191b}.lvlb-h{display:flex;justify-content:space-between;align-items:center;padding:16px 18px 12px;border-bottom:3px solid #008584}.lvlb-h span{font:500 30px/28px Teko,Arial,sans-serif;text-transform:uppercase;color:#fff;letter-spacing:.02em}.lvlb-h a{font:500 19px/26px Teko,Arial,sans-serif;color:#ffd23f!important;text-decoration:none;text-transform:uppercase}.lvlb-g{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:14px;padding:16px 16px 0}.lvlb-c{border:1px solid #2c3134;border-radius:12px;overflow:hidden;background:#1e2225}.lvlb-c h5{margin:0!important;padding:11px 14px 7px;background:#111314;font:500 22px/1 Teko,Arial,sans-serif!important;text-transform:uppercase;letter-spacing:.03em;border-bottom:2px solid #008584}.lvlb-c h5 a{color:#fff!important;text-decoration:none}.lvlb-c h5{position:relative;display:flex;align-items:center;gap:8px}.lvlb-c{overflow:visible}.lvlb-c h5{border-radius:11px 11px 0 0}.lvlb-c .q{display:inline-flex;align-items:center;justify-content:center;width:20px;height:20px;border-radius:50%;border:1.5px solid #ffd23f;color:#ffd23f;font:700 13px/1 Arial,sans-serif;cursor:pointer;position:relative;outline:0}.lvlb-c .q .tp{display:none;position:absolute;top:calc(100% + 8px);left:50%;transform:translateX(-50%);z-index:20;white-space:nowrap;background:#ffd23f;color:#17191b;font:600 13px/1.5 Arial,sans-serif;text-transform:none;letter-spacing:0;padding:8px 12px;border-radius:8px;box-shadow:0 6px 16px rgba(0,0,0,.45)}.lvlb-c .q .tp:before{content:"";position:absolute;top:-5px;left:50%;margin-left:-5px;border:5px solid transparent;border-top:0;border-bottom-color:#ffd23f}.lvlb-c .q:hover .tp,.lvlb-c .q:focus .tp{display:block}.lvlb-c ol{list-style:none;margin:0;padding:4px 0}.lvlb-c li{display:flex;align-items:center;gap:9px;padding:8px 14px;margin:0;border-bottom:1px solid rgba(255,255,255,.06)}.lvlb-c li:last-child{border-bottom:0}.lvlb-c .r{width:16px;font:600 19px/1 Teko,sans-serif;color:#8d9899}.lvlb-c li:first-child .r,.lvlb-c li:first-child .v{color:#ffd23f}.lvlb-c .lc{flex:0 0 34px;width:34px;height:34px;border-radius:50%;background:#fff;display:flex;align-items:center;justify-content:center;box-shadow:0 2px 6px rgba(0,0,0,.4)}.lvlb-c img{width:25px;height:25px;object-fit:contain}.lvlb-c .n{flex:1;min-width:0}.lvlb-c .n b{display:block;font:700 14px/1.15 Montserrat,Arial,sans-serif;text-transform:uppercase;color:#fff;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.lvlb-c .n small{display:block;font:12px/1.2 Arial,sans-serif;color:#9aa5a6;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.lvlb-c .v{font:600 28px/1 Teko,sans-serif;color:#fff}.lvlb-ft{font:12px Arial,sans-serif;color:#9aa5a6;margin:12px 18px 0}@media(max-width:1100px){.lvlb-g{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:600px){.lvlb-g{grid-template-columns:1fr;padding:12px 10px 0}.lvlb-h span{font-size:26px}}</style>';
	$h .= '<section class="lvlb"><div class="lvlb-h"><span>Statewide Leaders</span><a href="' . esc_url( $url ) . '">All leaders ›</a></div><div class="lvlb-g">';
	foreach ( $cats as $k => $lab ) {
		$L = array_values( array_filter( $P, function ( $p ) use ( $k ) { return (int) ( $p[ $k ] ?? 0 ) > 0; } ) );
		usort( $L, function ( $x, $y ) use ( $k ) { return ( (int) $y[ $k ] - (int) $x[ $k ] ) ?: ( (int) $y['g'] - (int) $x['g'] ) ?: strcmp( $x['n'], $y['n'] ); } );
		$h .= '<div class="lvlb-c"><h5><a href="' . esc_url( $url ) . '">' . esc_html( $lab ) . '</a>' . ( $k === 'pts' ? '<span class="q" tabindex="0" role="button" aria-label="How points are totaled">?<span class="tp">Goal = <b>2 points</b><br>Assist = <b>1 point</b></span></span>' : '' ) . '</h5><ol>';
		if ( ! $L ) $h .= '<li><span class="n"><small>No ' . esc_html( strtolower( $lab ) ) . ' entered yet</small></span></li>';
		foreach ( array_slice( $L, 0, 5 ) as $i => $p ) {
			$h .= '<li><span class="r">' . ( $i + 1 ) . '</span><span class="lc"><img src="' . esc_url( content_url( '/uploads/lvay-logos/' . $slug( $p['tm'] ) . '.webp' ) ) . '" alt="" loading="lazy" onerror="this.style.visibility=\'hidden\'"></span><span class="n"><b>' . esc_html( $p['n'] ) . '</b><small>' . esc_html( $p['tm'] ) . '</small></span><span class="v">' . (int) $p[ $k ] . '</span></li>';
		}
		$h .= '</ol></div>';
	}
	$h .= '</div><p class="lvlb-ft">Stats entered by coaches · ' . (int) $teams . ' team' . ( $teams === 1 ? '' : 's' ) . ' reporting · Points = 2 per goal + 1 per assist</p></section>';
	return $h;
}
/* ---------- public feed of soccer player stats for the Graphic Builder (Nov 23, 2026) ---------- */
add_action( 'rest_api_init', function () {
	register_rest_route( 'lvay/v1', '/soccer-leaders', array(
		'methods' => 'GET', 'permission_callback' => '__return_true',
		'callback' => function ( $r ) {
			$sp = $r->get_param( 'sp' ) === 'girls_soccer' ? 'girls_soccer' : 'boys_soccer';
			$tk = 'lvay_cs_lb_' . $sp; $P = get_transient( $tk );
			if ( ! is_array( $P ) ) { $D = lvay_cs_players( $sp ); $P = array(); foreach ( (array) $D['players'] as $p ) { unset( $p['log'] ); $P[] = $p; } set_transient( $tk, $P, 10 * MINUTE_IN_SECONDS ); }
			$ov = $sp === 'boys_soccer' ? array( 'dutchtown' => content_url( '/uploads/2026/11/dutchtown-boys-soccer.webp' ) ) : array();
			$out = array(); $teams = array();
			foreach ( $P as $p ) {
				$sl = trim( preg_replace( '/[^a-z0-9]+/', '-', str_replace( '&', 'and', strtolower( $p['tm'] ) ) ), '-' );
				$teams[ $p['tm'] ] = 1;
				$out[] = array( 'n' => $p['n'], 'tm' => $p['tm'], 'pos' => $p['pos'] ?? '', 'gr' => lvay_cs_grade( $p['gr'] ?? '' ), 'num' => $p['num'] ?? '', 'div' => $p['div'] ?? '', 'dist' => $p['dist'] ?? '',
					'gp' => (int) ( $p['gp'] ?? 0 ), 'g' => (int) $p['g'], 'a' => (int) $p['a'], 'pts' => (int) ( $p['pts'] ?? 0 ), 'sv' => (int) $p['sv'], 'ga' => (int) $p['ga'], 'so' => (float) $p['so'],
					'logo' => $ov[ $sl ] ?? content_url( '/uploads/lvay-logos/' . $sl . '.webp' ) );
			}
			$res = new WP_REST_Response( array( 'sport' => $sp, 'teams' => count( $teams ), 'players' => $out ) );
			$res->header( 'Cache-Control', 'public, max-age=300' );
			return $res;
		},
	) );
} );
/* ---------- Homepage rotation banners: Boys / Girls Soccer Statewide Leaders (Nov 23, 2026) — listed in #120 lvay_br_banners() ---------- */
function lvay_cs_leader_banner( $sp ) {
	if ( ! function_exists( 'lvay_cs_players' ) ) return '';
	$tk = 'lvay_cs_lb_' . $sp; $P = get_transient( $tk );
	if ( ! is_array( $P ) ) { $D = lvay_cs_players( $sp ); $P = array(); foreach ( (array) $D['players'] as $p ) { unset( $p['log'] ); $P[] = $p; } set_transient( $tk, $P, 10 * MINUTE_IN_SECONDS ); }
	if ( ! $P ) return '';
	$g = $sp === 'girls_soccer' ? 'Girls' : 'Boys';
	$url = home_url( $sp === 'girls_soccer' ? '/girls-soccer-leaders/' : '/boys-soccer-leaders/' );
	$slug = function ( $n ) { return trim( preg_replace( '/[^a-z0-9]+/', '-', str_replace( '&', 'and', strtolower( $n ) ) ), '-' ); };
	$ov = $sp === 'boys_soccer' ? array( 'dutchtown' => content_url( '/uploads/2026/11/dutchtown-boys-soccer.webp' ) ) : array();
	$rows = '';
	foreach ( array( array( 'g', 'Goals', 'goals' ), array( 'a', 'Assists', 'assists' ), array( 'sv', 'Saves', 'saves' ) ) as $c ) {
		$L = array_values( array_filter( $P, function ( $p ) use ( $c ) { return (int) ( $p[ $c[0] ] ?? 0 ) > 0; } ) );
		if ( ! $L ) continue;
		usort( $L, function ( $x, $y ) use ( $c ) { return ( (int) $y[ $c[0] ] - (int) $x[ $c[0] ] ) ?: ( (int) $y['g'] - (int) $x['g'] ); } );
		$p = $L[0]; $sl = $slug( $p['tm'] ); $lg = $ov[ $sl ] ?? content_url( '/uploads/lvay-logos/' . $sl . '.webp' );
		$rows .= '<li><span class="k">' . esc_html( $c[1] ) . '</span><span class="c"><img src="' . esc_url( $lg ) . '" alt=""></span><span class="n"><b>' . esc_html( $p['n'] ) . '</b><small>' . esc_html( $p['tm'] ) . '</small></span><span class="v">' . (int) $p[ $c[0] ] . '<i>' . esc_html( $c[2] ) . '</i></span></li>';
	}
	static $css = false; $st = '';
	if ( ! $css ) { $css = true; $st = '<style>.lvslb-wrap{container:lvslb/inline-size;flex:1 1 auto;width:100%}.lvbr-slide>.lvslb-wrap{flex:1 1 auto}.lvslb{position:relative;display:grid;grid-template-columns:170px minmax(0,1fr) 360px;align-items:center;gap:22px;height:185px;box-sizing:border-box;padding:0 26px 0 18px;overflow:hidden;border-radius:12px;text-decoration:none!important;color:#fff!important;background:radial-gradient(520px 260px at 92% 0%,rgba(0,133,132,.55),transparent 65%),linear-gradient(100deg,#0b0d0d 0%,#13191a 55%,#062f2f 100%);font-family:Montserrat,Arial,sans-serif}.lvslb:before{content:"";position:absolute;inset:0;background:repeating-linear-gradient(115deg,rgba(255,255,255,.035) 0 2px,transparent 2px 14px);pointer-events:none}.lvslb .cr{height:160px!important;width:auto!important;max-width:none!important;justify-self:center;filter:drop-shadow(0 6px 14px rgba(0,0,0,.5))}.lvslb .tx{min-width:0;position:relative}.lvslb .kk{display:inline-block;white-space:nowrap;background:#ffd23f;color:#111;font:800 12px/1 Montserrat,Arial,sans-serif!important;letter-spacing:.14em;text-transform:uppercase;padding:6px 10px 5px;border-radius:4px}.lvslb h3{margin:7px 0 0!important;font:900 40px/.95 Montserrat,Arial,sans-serif!important;text-transform:uppercase;color:#fff!important;letter-spacing:.005em}.lvslb h3 em{font-style:normal;color:#19c3c0}.lvslb p{margin:5px 0 0!important;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font:500 15px/1.35 Arial,sans-serif!important;color:#d7e1e1!important}.lvslb .bt{display:flex;gap:8px;margin-top:9px}.lvslb .bt span{white-space:nowrap;font:800 13px/1 Montserrat,Arial,sans-serif;letter-spacing:.06em;text-transform:uppercase;padding:8px 14px 7px;border-radius:999px;background:#008584;color:#fff}.lvslb ul{list-style:none;margin:0!important;padding:10px 12px!important;background:rgba(255,255,255,.96);border-radius:12px;box-shadow:0 10px 24px rgba(0,0,0,.35);position:relative}.lvslb li{display:grid;grid-template-columns:64px 34px minmax(0,1fr) auto;align-items:center;gap:8px;padding:6px 0;margin:0!important;border-bottom:1px solid #e6ebeb;color:#111}.lvslb li:last-child{border-bottom:0}.lvslb li .k{font:800 10px/1.1 Montserrat,Arial,sans-serif;letter-spacing:.06em;text-transform:uppercase;color:#008584}.lvslb li img{width:32px!important;height:32px!important;object-fit:contain;display:block}.lvslb li .n{min-width:0}.lvslb li b{display:block;font:800 14px/1.1 Montserrat,Arial,sans-serif;text-transform:uppercase;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.lvslb li small{display:block;font:500 11px/1.2 Arial,sans-serif;color:#666;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.lvslb li .v{font:900 26px/1 Montserrat,Arial,sans-serif;color:#111;text-align:right}.lvslb li .v i{display:block;font:700 9px/1 Arial,sans-serif;font-style:normal;color:#777;letter-spacing:.06em;text-transform:uppercase;margin-top:2px}@container lvslb (max-width:900px){.lvslb{grid-template-columns:120px minmax(0,1fr) 290px;gap:14px;height:154px}.lvslb .cr{height:130px!important}.lvslb h3{font-size:34px!important}.lvslb p{display:none}.lvslb .kk{font-size:10px!important}.lvslb .bt span{font-size:11px!important;padding:7px 10px 6px}.lvslb li{grid-template-columns:52px 28px minmax(0,1fr) auto;padding:4px 0}.lvslb li img{width:26px!important;height:26px!important}}@container lvslb (max-width:620px){.lvslb{grid-template-columns:86px minmax(0,1fr);height:150px;padding:0 14px 0 8px}.lvslb ul{display:none}.lvslb .cr{height:110px!important}.lvslb h3{font-size:27px!important}}</style>'; }
	return $st . '<div class="lvslb-wrap"><a class="lvslb" href="' . esc_url( $url ) . '"><img class="cr" src="' . esc_url( content_url( '/uploads/2026/11/lvay-soccer-crest-header.webp' ) ) . '" alt=""><div class="tx"><span class="kk">New · ' . $g . ' Soccer</span><h3>Statewide<br><em>Leaders</em></h3><p>Goals, assists, points &amp; saves for every player, entered by the coaches.</p><div class="bt"><span>See the ' . strtolower( $g ) . ' leaders ›</span></div></div><ul>' . $rows . '</ul></a></div>';
}
function lvay_bss_promo_banner() { return lvay_cs_leader_banner( 'boys_soccer' ); }
function lvay_gss_promo_banner() { return lvay_cs_leader_banner( 'girls_soccer' ); }
/* shutouts can be split between two keepers: 0, .5 or 1 per game (Nov 23, 2026, Mark) */
function lvay_cs_half( $v, $game = true ) {
	$n = round( (float) str_replace( ',', '.', (string) $v ) * 2 ) / 2;
	$n = max( 0, min( $game ? 1 : 999, $n ) );
	return $n == floor( $n ) ? (int) $n : $n;
}
/* ---------- STATEWIDE STATS admin hub — Mark only (Nov 23, 2026): pick any boys/girls school and open its stats form ---------- */
add_shortcode( 'lvay_cs_admin_hub', function () {
	if ( 260975255 !== get_current_user_id() ) return '<p style="font:18px Arial;padding:20px">This page is private.</p>';
	$idx = (array) get_option( 'lvay_cs_index', array() );
	$have = array();
	foreach ( $idx as $opt => $e ) $have[ ( $e['sp'] ?? '' ) . '|' . strtolower( $e['tm'] ?? '' ) ] = $e;
	$tz = new DateTimeZone( 'America/Chicago' );
	$ord = array( 'Division I' => 1, 'Division II' => 2, 'Division III' => 3, 'Division IV' => 4 );
	ob_start(); ?>
<style>
.lvsh{max-width:1100px;margin:0 auto 40px;font-family:Arial,sans-serif;color:#111}
.lvsh h1{font:900 38px/1 Montserrat,Arial,sans-serif!important;text-transform:uppercase;color:#008584!important;margin:10px 0 6px!important}
.lvsh .sub{color:#555;margin:0 0 16px}
.lvsh .bar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 14px}
.lvsh .bar button{font:800 15px Arial,sans-serif;text-transform:uppercase;padding:10px 18px;border-radius:999px;border:2px solid #111;background:#fff;color:#111;cursor:pointer}
.lvsh .bar button.on{background:#111;color:#fff}
.lvsh .bar input{flex:1 1 220px;height:44px;border:2px solid #008584;border-radius:999px;padding:0 16px;font-size:16px}
.lvsh .bar select{height:44px;border:2px solid #ccc;border-radius:999px;padding:0 12px;font-size:15px}
.lvsh .cnt{font-size:13px;color:#555;margin:0 0 8px}
.lvsh .row{display:grid;grid-template-columns:minmax(0,1fr) 120px minmax(0,1.4fr) auto;gap:10px;align-items:center;padding:10px 12px;border:1px solid #e1e6e6;border-radius:10px;margin:0 0 6px;background:#fff}
.lvsh .row b{font-size:16px}.lvsh .row .dv{font-size:13px;color:#555}
.lvsh .st{font-size:13px;color:#777}.lvsh .st.ok{color:#0a7a3b;font-weight:700}
.lvsh .row a{font:800 13px Arial,sans-serif;text-transform:uppercase;text-decoration:none;background:#008584;color:#fff!important;padding:9px 14px;border-radius:8px;white-space:nowrap}
.lvsh .row.ok{border-left:5px solid #0a7a3b}
@media(max-width:700px){.lvsh .row{grid-template-columns:1fr auto}.lvsh .row .dv,.lvsh .row .st{grid-column:1}}
</style>
<div class="lvsh" id="lvsh">
	<h1>Statewide Stats</h1>
	<p class="sub">Admin only (you). Pick any school to open its stats form and add or fix anything. Saves you make show up as entered by the name you type on the form.</p>
	<div class="bar"><button type="button" class="on" data-sp="boys_soccer">Boys Soccer</button><button type="button" data-sp="girls_soccer">Girls Soccer</button>
		<select id="lvsh-f"><option value="">All schools</option><option value="ok">Stats entered</option><option value="no">No stats yet</option></select>
		<input id="lvsh-q" type="search" placeholder="Find a school…"></div>
	<p class="cnt" id="lvsh-c"></p>
	<?php foreach ( array( 'boys_soccer' => 'Boys', 'girls_soccer' => 'Girls' ) as $sp => $g ) :
		$S = lvay_cs_schools( $sp ); uksort( $S, function ( $a, $b ) use ( $S, $ord ) { return ( ( $ord[ $S[ $a ]['div'] ] ?? 9 ) - ( $ord[ $S[ $b ]['div'] ] ?? 9 ) ) ?: strcasecmp( $a, $b ); } ); ?>
	<div class="lst" data-sp="<?php echo esc_attr( $sp ); ?>"<?php echo $sp === 'girls_soccer' ? ' hidden' : ''; ?>>
		<?php foreach ( $S as $tm => $info ) : $e = $have[ $sp . '|' . strtolower( $tm ) ] ?? null; ?>
		<div class="row<?php echo $e ? ' ok' : ''; ?>" data-n="<?php echo esc_attr( strtolower( $tm ) ); ?>" data-ok="<?php echo $e ? 'ok' : 'no'; ?>">
			<b><?php echo esc_html( $tm ); ?></b>
			<span class="dv"><?php echo esc_html( preg_replace( '/^Division\s+/', 'DIV ', $info['div'] ) . ( $info['dist'] !== '' ? ' - ' . $info['dist'] : '' ) ); ?><?php echo $info['rec'] !== '' ? ' · ' . esc_html( $info['rec'] ) : ''; ?></span>
			<span class="st<?php echo $e ? ' ok' : ''; ?>"><?php echo $e ? '✅ ' . (int) ( $e['players'] ?? 0 ) . ' players · ' . esc_html( wp_date( 'M j g:i a', (int) ( $e['updated'] ?? 0 ), $tz ) ) . ( ! empty( $e['by'] ) ? ' · ' . esc_html( $e['by'] ) : '' ) : 'No stats yet'; ?></span>
			<a href="<?php echo esc_url( lvay_cs_link( $sp, $tm ) ); ?>" target="_blank" rel="noopener">Open stats ›</a>
		</div>
		<?php endforeach; ?>
	</div>
	<?php endforeach; ?>
</div>
<script>
(function(){var R=document.getElementById('lvsh');if(!R)return;var SP='boys_soccer',q=document.getElementById('lvsh-q'),f=document.getElementById('lvsh-f'),cn=document.getElementById('lvsh-c');
function go(){var t=q.value.trim().toLowerCase(),fv=f.value,n=0,ok=0;[].forEach.call(R.querySelectorAll('.lst'),function(L){var on=L.getAttribute('data-sp')===SP;L.hidden=!on;if(!on)return;[].forEach.call(L.querySelectorAll('.row'),function(r){var show=(!t||r.getAttribute('data-n').indexOf(t)>-1)&&(!fv||r.getAttribute('data-ok')===fv);r.style.display=show?'':'none';if(show)n++;if(r.getAttribute('data-ok')==='ok')ok++;});});cn.textContent=n+' schools shown · '+ok+' have entered stats';}
[].forEach.call(R.querySelectorAll('[data-sp]'),function(b){if(b.tagName!=='BUTTON')return;b.addEventListener('click',function(){SP=b.getAttribute('data-sp');[].forEach.call(R.querySelectorAll('.bar button'),function(x){x.classList.toggle('on',x===b);});go();});});
q.addEventListener('input',go);f.addEventListener('change',go);go();})();
</script>
	<?php return ob_get_clean();
} );
/* staff: add one coach to the Text the Coaches list (Nov 23, 2026) — [name, phone, [[b|g, school]], optional LVAY display name] */
add_action( 'wp_ajax_lvay_cs_contact_add', function () {
	if ( ! current_user_can( 'manage_options' ) ) wp_send_json_error( 'no' );
	$x = json_decode( wp_unslash( $_POST['c'] ?? '' ), true );
	if ( ! is_array( $x ) || empty( $x[0] ) || empty( $x[1] ) || empty( $x[2] ) ) wp_send_json_error( 'bad' );
	$all = (array) get_option( 'lvay_cs_contacts', array() );
	$ph = preg_replace( '/\D/', '', $x[1] );
	foreach ( $all as $i => $c ) if ( preg_replace( '/\D/', '', $c[1] ) === $ph ) unset( $all[ $i ] );
	$all[] = array( sanitize_text_field( $x[0] ), $ph, array_map( function ( $t ) { return array( $t[0] === 'b' ? 'b' : 'g', sanitize_text_field( $t[1] ) ); }, (array) $x[2] ), sanitize_text_field( $x[3] ?? '' ) );
	update_option( 'lvay_cs_contacts', array_values( $all ), false );
	wp_send_json_success( count( $all ) );
} );
/* ---------- Verified Coach badge for coaches who open their team link while signed in (Nov 23, 2026, Mark) ---------- */
function lvay_cs_award_coach( $uid ) {
	$uid = (int) $uid; if ( ! $uid || user_can( $uid, 'edit_users' ) ) return false;
	$aw = json_decode( (string) get_user_meta( $uid, 'lvay_bdg_awards', true ), true ); if ( ! is_array( $aw ) ) $aw = array();
	if ( in_array( 'coach', $aw, true ) ) return false;
	$aw[] = 'coach'; update_user_meta( $uid, 'lvay_bdg_awards', wp_json_encode( array_values( $aw ) ) );
	$er = json_decode( (string) get_user_meta( $uid, 'lvay_bdg_earned', true ), true ); if ( ! is_array( $er ) ) $er = array();
	if ( empty( $er['coach'] ) ) { $er['coach'] = time(); update_user_meta( $uid, 'lvay_bdg_earned', wp_json_encode( $er ) ); }
	update_user_meta( $uid, 'lvay_cs_vc_auto', time() );
	return true;
}
function lvay_cs_link_user( $uid, $sp, $tm ) {
	$uf = (array) get_user_meta( $uid, 'lvay_cs_forms', true ); $hv = false;
	foreach ( $uf as $f ) { if ( is_array( $f ) && ( $f['sp'] ?? '' ) === $sp && strtolower( $f['tm'] ?? '' ) === strtolower( $tm ) ) $hv = true; }
	if ( ! $hv ) { $uf[] = array( 'sp' => $sp, 'tm' => $tm ); update_user_meta( $uid, 'lvay_cs_forms', array_slice( array_values( array_filter( $uf, 'is_array' ) ), -6 ) ); }
}
/* a coach opened the link before signing up: the header menu sends the links remembered in this browser; valid ones are added to the account + badge */
add_action( 'wp_ajax_lvay_cs_claim', function () {
	$uid = get_current_user_id(); if ( ! $uid ) wp_send_json_error( 'no' );
	$urls = json_decode( wp_unslash( (string) ( $_POST['u'] ?? '[]' ) ), true ); $n = 0;
	foreach ( array_slice( (array) $urls, 0, 6 ) as $u ) {
		$q = array(); parse_str( (string) wp_parse_url( (string) $u, PHP_URL_QUERY ), $q );
		$sp = sanitize_key( $q['sp'] ?? '' ); $tm = sanitize_text_field( (string) ( $q['tm'] ?? '' ) ); $k = sanitize_text_field( (string) ( $q['k'] ?? '' ) );
		if ( ! lvay_cs_valid( $sp, $tm, $k ) ) continue;
		lvay_cs_link_user( $uid, $sp, $tm ); $n++;
	}
	if ( $n ) lvay_cs_award_coach( $uid );
	wp_send_json_success( $n );
} );
/* one-time staff tool: give Verified Coach to members who already have a team stats form on their account */
add_action( 'wp_ajax_lvay_cs_vc_backfill', function () {
	if ( ! current_user_can( 'manage_options' ) ) wp_send_json_error( 'no' );
	$out = array();
	foreach ( get_users( array( 'meta_key' => 'lvay_cs_forms', 'fields' => array( 'ID', 'user_login', 'display_name' ), 'number' => 500 ) ) as $u ) {
		$f = (array) get_user_meta( $u->ID, 'lvay_cs_forms', true ); if ( ! $f ) continue;
		$out[] = array( $u->user_login, $u->display_name, implode( ', ', array_map( function ( $x ) { return ( $x['tm'] ?? '' ) . ' ' . ( ( $x['sp'] ?? '' ) === 'girls_soccer' ? 'G' : 'B' ); }, array_filter( $f, 'is_array' ) ) ), user_can( $u->ID, 'edit_users' ) ? 'admin' : ( ! empty( $_POST['go'] ) && lvay_cs_award_coach( $u->ID ) ? 'awarded' : 'had' ) );
	}
	wp_send_json_success( $out );
} );
/* one-time: reset Mark's own stats-form list to Calvary boys only (Nov 23, 2026) */
add_action( 'wp_ajax_lvay_cs_mark_forms', function () { if ( 260975255 !== get_current_user_id() ) wp_send_json_error( 'no' ); update_user_meta( 260975255, 'lvay_cs_forms', array( array( 'sp' => 'boys_soccer', 'tm' => 'Calvary Baptist' ) ) ); wp_send_json_success(); } );

/* Grade cleanup: Senior/Sr -> 12, Junior/Jr -> 11, Soph/So -> 10, Fresh/Fr -> 9, "8th" -> 8 */
if ( ! function_exists( 'lvay_cs_grade' ) ) {
	function lvay_cs_grade( $v ) {
		$s = strtolower( trim( (string) $v ) );
		if ( $s === '' ) return '';
		if ( preg_match( '/^(\d{1,2})/', $s, $m ) ) return (string) (int) $m[1];
		if ( preg_match( '/^(sen|sr)/', $s ) ) return '12';
		if ( preg_match( '/^(jun|jr)/', $s ) ) return '11';
		if ( preg_match( '/^(sop|so)/', $s ) ) return '10';
		if ( preg_match( '/^(fre|fr)/', $s ) ) return '9';
		return mb_substr( trim( (string) $v ), 0, 4 );
	}
}
add_action( 'init', function () {
	if ( get_option( 'lvay_cs_grfix' ) === '1' ) return;
	delete_transient( 'lvay_cs_lb_boys_soccer' );
	delete_transient( 'lvay_cs_lb_girls_soccer' );
	update_option( 'lvay_cs_grfix', '1', false );
} );


/* One-time fix: Gage Mueller (St. Amant boys) grade 15 -> 12 */
add_action( 'init', function () {
	if ( get_option( 'lvay_cs_fix_gage' ) === '1' ) return;
	$key = 'lvay_cs_boys_soccer_' . md5( strtolower( 'St. Amant' ) );
	$d = get_option( $key );
	if ( is_array( $d ) ) {
		$n = 0;
		$walk = function ( &$a ) use ( &$walk, &$n ) {
			if ( ! is_array( $a ) ) return;
			if ( isset( $a['n'], $a['gr'] ) && strtolower( trim( $a['n'] ) ) === 'gage mueller' && (string) $a['gr'] === '15' ) { $a['gr'] = '12'; $n++; }
			foreach ( $a as &$v ) if ( is_array( $v ) ) $walk( $v );
		};
		$walk( $d );
		if ( $n ) update_option( $key, $d, false );
		update_option( 'lvay_cs_fix_gage_n', $n, false );
	}
	delete_transient( 'lvay_cs_lb_boys_soccer' );
	update_option( 'lvay_cs_fix_gage', '1', false );
} );


/* One-time: rewrite stored grades as numbers in every team's saved stats */
add_action( 'init', function () {
	if ( get_option( 'lvay_cs_fix_grades_all' ) === '1' ) return;
	global $wpdb;
	$keys = $wpdb->get_col( "SELECT option_name FROM {$wpdb->options} WHERE option_name LIKE 'lvay\\_cs\\_boys\\_soccer\\_%' OR option_name LIKE 'lvay\\_cs\\_girls\\_soccer\\_%'" );
	$log = array();
	foreach ( (array) $keys as $key ) {
		$d = get_option( $key );
		if ( ! is_array( $d ) ) continue;
		$n = 0;
		$walk = function ( &$a ) use ( &$walk, &$n ) {
			if ( ! is_array( $a ) ) return;
			if ( isset( $a['n'], $a['gr'] ) && is_string( $a['n'] ) ) { $g = lvay_cs_grade( $a['gr'] ); if ( (string) $g !== (string) $a['gr'] ) { $a['gr'] = $g; $n++; } }
			foreach ( $a as &$v ) if ( is_array( $v ) ) $walk( $v );
		};
		$walk( $d );
		if ( $n ) { update_option( $key, $d, false ); $log[ $key ] = $n; }
	}
	delete_transient( 'lvay_cs_lb_boys_soccer' );
	delete_transient( 'lvay_cs_lb_girls_soccer' );
	update_option( 'lvay_cs_fix_grades_all_log', $log, false );
	update_option( 'lvay_cs_fix_grades_all', '1', false );
} );

/* Player share card (Mark, Nov 24 2026): "Share Player Card" in the player lightbox + yellow SHARE THIS PLAYER button under it.
 * Draws a 1080x1350 card (LVAY logo, school logo, chips, stats, last 3 games) on a canvas; phones open the share sheet (Save to Photos / Instagram / Facebook), computers download the PNG. */
add_action('wp_footer', function () {
	if (!is_page(array(32522, 32523))) return;
	echo '<script id="lvay-player-share">' . <<<'LVSHJS'
(function(){
var SPORT=/girls/.test(location.pathname)?'GIRLS SOCCER':'BOYS SOCCER';
function li(src){return new Promise(function(res){if(!src)return res(null);var i=new Image();i.crossOrigin='anonymous';i.onload=function(){res(i)};i.onerror=function(){res(null)};i.src=src;});}
function fit(x,t,max,w,font){var s=max;do{x.font=font.replace('#',s);s-=2;}while(x.measureText(t).width>w&&s>20);return s;}
function rr(x,X,Y,W,H,r){x.beginPath();x.moveTo(X+r,Y);x.arcTo(X+W,Y,X+W,Y+H,r);x.arcTo(X+W,Y+H,X,Y+H,r);x.arcTo(X,Y+H,X,Y,r);x.arcTo(X,Y,X+W,Y,r);x.closePath();}
function read(m){var q=function(s){var e=m.querySelector(s);return e?e.textContent.trim():''};
 var chips=[].map.call(m.querySelectorAll('.chips>div'),function(d){return [d.querySelector('small').textContent,d.querySelector('b').textContent]});
 var tl=[].map.call(m.querySelectorAll('.tl>div'),function(d){return [d.querySelector('small').textContent,d.querySelector('b').textContent]});
 var gm=[].map.call(m.querySelectorAll('tbody tr'),function(tr){return [].map.call(tr.children,function(td){return td.textContent.trim()})}).filter(function(r){return r.length>2});
 var im=m.querySelector('.top .c img');return {n:q('h2'),tm:q('.sc'),lg:im?im.src:'',chips:chips,tl:tl,gm:gm,cols:[].map.call(m.querySelectorAll('thead th'),function(t){return t.textContent})};}
async function draw(d){var W=1080,H=1350,c=document.createElement('canvas');c.width=W;c.height=H;var x=c.getContext('2d');
 await document.fonts.load('40px "Bebas Neue"').catch(function(){});
 var g=x.createLinearGradient(0,0,0,H);g.addColorStop(0,'#1d2022');g.addColorStop(1,'#0e0f10');x.fillStyle=g;x.fillRect(0,0,W,H);
 x.save();x.globalAlpha=.07;x.strokeStyle='#00b3b0';x.lineWidth=26;for(var k=-H;k<W;k+=90){x.beginPath();x.moveTo(k,0);x.lineTo(k+H,H);x.stroke();}x.restore();
 x.fillStyle='#008584';x.fillRect(0,0,W,14);x.fillRect(0,H-14,W,14);
 var BB='"Bebas Neue", Impact, sans-serif';
 var [logo,lvay]=await Promise.all([li(d.lg),li('/wp-content/uploads/2025/01/WHITELVAYCLEAR.png')]);
 // top tag
 x.fillStyle='#f5c518';x.font='44px '+BB;x.textBaseline='alphabetic';x.fillText(SPORT+' · STATEWIDE LEADERS',64,96);
 x.fillStyle='#9aa3a8';x.font='30px '+BB;x.fillText('2026–27 SEASON',64,134);
 if(lvay){var lw=230,lh=lw*lvay.height/lvay.width;x.drawImage(lvay,W-64-lw,48,lw,lh);}
 // school logo circle
 var cy=330;x.fillStyle='#fff';x.beginPath();x.arc(W/2,cy,130,0,7);x.fill();x.strokeStyle='#008584';x.lineWidth=10;x.stroke();
 if(logo){var s=Math.min(190/logo.width,190/logo.height);x.drawImage(logo,W/2-logo.width*s/2,cy-logo.height*s/2,logo.width*s,logo.height*s);}
 x.textAlign='center';x.fillStyle='#fff';fit(x,d.n.toUpperCase(),120,W-120,'#px '+BB);x.fillText(d.n.toUpperCase(),W/2,580);
 x.fillStyle='#00b3b0';fit(x,d.tm.toUpperCase(),52,W-160,'#px '+BB);x.fillText(d.tm.toUpperCase(),W/2,640);
 // chips
 var ch=d.chips.filter(function(c){return c[1]&&c[1]!=='–'}).slice(0,4),cw=220,gap=20,sx=W/2-(ch.length*cw+(ch.length-1)*gap)/2;
 ch.forEach(function(c,i){var X=sx+i*(cw+gap);rr(x,X,680,cw,96,14);x.fillStyle='#24282b';x.fill();x.fillStyle='#9aa3a8';x.font='26px '+BB;x.fillText(c[0].toUpperCase(),X+cw/2,716);x.fillStyle='#fff';fit(x,c[1],40,cw-20,'#px '+BB);x.fillText(c[1],X+cw/2,760);});
 // stat tiles
 var tl=d.tl.slice(0,6),per=tl.length>3?3:tl.length,rows=Math.ceil(tl.length/per),tw=(W-128-(per-1)*24)/per,th=rows>1?170:220;
 tl.forEach(function(t,i){var r=Math.floor(i/per),cI=i%per,X=64+cI*(tw+24),Y=810+r*(th+20);rr(x,X,Y,tw,th,18);x.fillStyle=i===0?'#008584':'#24282b';x.fill();
  x.fillStyle=i===0?'#fff':'#f5c518';x.font=(rows>1?100:130)+'px '+BB;x.fillText(t[1],X+tw/2,Y+th*0.66);x.fillStyle=i===0?'#d9f3f2':'#9aa3a8';x.font='30px '+BB;x.fillText(t[0].toUpperCase(),X+tw/2,Y+th-22);});
 // recent games
 var G=d.gm.slice(0,rows>1?0:3);if(G.length){var gy=rows>1?1206:1080;x.textAlign='left';x.fillStyle='#f5c518';x.font='34px '+BB;x.fillText('RECENT GAMES',64,gy);x.fillStyle='#008584';x.fillRect(64,gy+12,W-128,4);var hc=d.cols;G.forEach(function(r,i){var Y=gy+54+i*42;x.textAlign='left';x.fillStyle='#9aa3a8';x.font='30px '+BB;x.fillText(r[0].toUpperCase(),64,Y);x.fillStyle='#fff';var op=r[1].toUpperCase();fit(x,op,30,420,'#px '+BB);x.fillText(op,190,Y);x.font='30px '+BB;x.fillStyle=/^W/.test(r[2])?'#2ecc71':/^L/.test(r[2])?'#e74c3c':'#ddd';x.fillText(r[2],640,Y);x.textAlign='right';var st=[];for(var k=3;k<r.length;k++)if(+r[k])st.push(r[k]+' '+hc[k]);x.fillStyle='#f5c518';x.fillText(st.join(' · ')||'—',W-64,Y);});x.textAlign='center';}
 // footer
 var fy=H-58;x.fillStyle='#fff';x.font='38px '+BB;x.fillText('LOUISIANAVSALLYALL.COM',W/2,fy);
 x.fillStyle='#9aa3a8';x.font='24px '+BB;x.fillText('STATS ENTERED BY COACHES · LVAY STATEWIDE LEADERS',W/2,fy+30);
 return c;}
function preview(c,d){var u=c.toDataURL('image/png');var v=document.createElement('div');v.className='lvsh-pv';
 v.innerHTML='<div class="in"><img src="'+u+'"><div class="bt"><button class="s">Share / Save to Photos</button><a class="d" download="lvay-'+d.n.toLowerCase().replace(/[^a-z0-9]+/g,'-')+'.png" href="'+u+'">Download PNG</a><button class="cl">Close</button></div></div>';
 document.body.appendChild(v);v.querySelector('.cl').onclick=function(){v.remove()};v.onclick=function(e){if(e.target===v)v.remove()};
 v.querySelector('.s').onclick=function(){c.toBlob(function(b){var f=new File([b],'lvay-player.png',{type:'image/png'});if(navigator.canShare&&navigator.canShare({files:[f]}))navigator.share({files:[f]}).catch(function(){});else v.querySelector('.d').click();});};}
var st=document.createElement('style');st.textContent='.lvpm .lvsh-b{display:inline-flex;align-items:center;gap:8px;margin:0 0 14px;padding:10px 18px;border:0;border-radius:999px;background:#008584;color:#fff;font:700 15px/1 system-ui;cursor:pointer}.lvpm .lvsh-b:hover{background:#00a3a1}.lvpm:has(.lvsh-big){flex-direction:column;gap:14px}.lvpm:has(.lvsh-big) .bx{max-height:calc(100vh - 120px)!important}.lvsh-big{display:flex;align-items:center;justify-content:center;gap:10px;width:min(420px,90vw);padding:16px 22px;border:0;border-radius:999px;background:#f5c518;color:#111;font:800 18px/1 system-ui;letter-spacing:.3px;cursor:pointer;box-shadow:0 6px 24px rgba(0,0,0,.5)}.lvsh-big:hover{background:#ffd633}.lvsh-big img{height:26px;width:auto}.lvsh-pv{position:fixed;inset:0;z-index:100000;background:rgba(0,0,0,.82);display:flex;align-items:center;justify-content:center;padding:16px}.lvsh-pv .in{max-width:min(460px,94vw);text-align:center}.lvsh-pv img{width:100%;border-radius:10px;box-shadow:0 10px 40px #000}.lvsh-pv .bt{display:flex;gap:10px;justify-content:center;margin-top:12px;flex-wrap:wrap}.lvsh-pv .bt>*{padding:10px 16px;border-radius:999px;border:0;font:700 14px system-ui;cursor:pointer;text-decoration:none}.lvsh-pv .s{background:#008584;color:#fff}.lvsh-pv .d{background:#fff;color:#111}.lvsh-pv .cl{background:#333;color:#fff}';document.head.appendChild(st);
new MutationObserver(function(){var m=document.querySelector('.lvpm .bx');if(m&&!m.querySelector('.lvsh-b')){var b=document.createElement('button');b.type='button';b.className='lvsh-b';b.innerHTML='&#x2197; Share Player Card';var top=m.querySelector('.tl');top.parentNode.insertBefore(b,top.nextSibling);b.onclick=async function(){var d=read(m);preview(await draw(d),d);};var B=document.createElement('button');B.type='button';B.className='lvsh-big';B.innerHTML='<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round"><path d="M4 12v8a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-8"/><polyline points="16 6 12 2 8 6"/><line x1="12" y1="2" x2="12" y2="15"/></svg>SHARE THIS PLAYER';B.onclick=b.onclick;m.parentNode.appendChild(B);}}).observe(document.body,{childList:true});
})();
LVSHJS
	. '</script>';
}, 99);
