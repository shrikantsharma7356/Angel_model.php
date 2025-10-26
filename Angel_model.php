<?php
class Angel_model extends CI_Model {

    function __construct()
    {

    }

    public function dynamic_function($function_name, $args = array()) {
	    // Check if the function exists in the model
	    if (method_exists($this, $function_name)) {
		// Call the function dynamically
		    return call_user_func_array(array($this, $function_name), $args);
	    } else {
		    // Handle error if the function does not exist
		    return 'Function does not exist';
	    }
    }

    function update_angel_scriptlist()
    {
        $sql="TRUNCATE TABLE angel_script_list";
        $this->db->query($sql);
		ini_set('memory_limit', '2048M');
	    print "Going to Fetch ".ANGEL_SCRIPTLIST_URL."\n";
        $json_file = file_get_contents(ANGEL_SCRIPTLIST_URL);
        if(!$json_file){
            print "No Data Found";
            exit;
		}
		$dt=date("Y-m-d");
		$nifty_data = json_decode($json_file,true);
		$filename="/data/files/load_data_".$dt.".csv";
		exec("cp $filename /var/lib/mysql-files/angel_scripts_list.csv");

		$file = fopen($filename,"w");
		foreach($nifty_data as $v){
			fwrite($file,"NULL,".$v['token'].",'".$v['symbol']."','".$v['name']."','".$v['expiry']."',".$v['strike'].",".$v['lotsize'].",'".$v['instrumenttype']."','".$v['exch_seg']."',".$v['tick_size']."\n");
		}
		fclose($file);
		
		$sql="LOAD DATA LOCAL INFILE '/var/lib/mysql-files/angel_scripts_list.csv' IGNORE INTO TABLE angel_script_list FIELDS TERMINATED BY ',' ENCLOSED BY \"'\" LINES TERMINATED BY '\n'";
		print($sql);
		$this->db->query($sql);
    }

    function get_missing_iv_dates($click_db, $redis, $year, $month)
    {
	$dates = ["2023-01-26", "2023-03-07", "2023-03-27", "2023-03-30", "2023-04-04", "2023-04-07", "2023-04-14", "2023-05-01", "2023-06-29", "2023-08-15", "2023-09-19", "2023-10-02", "2023-10-24", "2023-11-14", "2023-11-27", "2023-12-25", "2024-01-26", "2024-03-08", "2024-03-25", "2024-03-29", "2024-04-11", "2024-04-17", "2024-05-01", "2024-05-20", "2024-06-17", "2024-07-17", "2024-08-15", "2024-09-18", "2024-10-02", "2024-11-01", "2024-11-15", "2024-11-20", "2024-12-25", "2025-02-26", "2025-03-14", "2025-03-31", "2025-04-10", "2025-04-14", "2025-04-18", "2025-05-01", "2025-08-15", "2025-08-27", "2025-10-02", "2025-10-21", "2025-10-22", "2025-11-05", "2025-12-25"];
	$holidays=array();
	foreach($dates as $v){
		$holidays[$v] = 1;
	}

	$sql="select date(adate) as dt ,count(1) as ct from hft_db_data.angel_nse_indexes_1min where toYear(adate)>2020 and nse_symbol='NIFTY' group by 1";
	$click_state=$click_db->select($sql);
	$tres=$click_state->rows();
	$clk_data=array();
	foreach($tres as $k=>$v){
		$clk_data[$v['dt']] = $v['ct'];
	}
	for($i=1; $i<=12;$i++){
	$month=$i;
	#print_r($clk_data);exit;
        // Create start and end dates for the month
        $start_date = new DateTime("$year-$month-01 09:16:00");
        $end_date = new DateTime("$year-$month-" . date('t', strtotime("$year-$month-01")) . " 15:29:00");
        
        $missing_dates = [];
        $current_date = clone $start_date;
	$broker = 'localhost';      // Replace with your MQTT broker address
        $port = 1883;               // Default MQTT port
        $clientId = 'phppub_' . uniqid();
        $mqtt = new \PhpMqtt\Client\MqttClient($broker, $port, $clientId);
        $mqtt->connect();

        // Iterate through each day
        while ($current_date <= $end_date) {
            // Skip weekends
	    $cur_dt=$current_date->format('Y-m-d');

	    if(isset($holidays[$cur_dt])){
		print "Found a Holiday on $cur_dt, skipping.\n";
                $current_date->modify('+1 day');
                continue;
	    }
	    if ($current_date->format('N') >= 6) {
		print "Found Saturday or Sunday ".$current_date->format('Y-m-d').", skipping.\n";
                $current_date->modify('+1 day');
                continue;
            }
	    if(!isset($clk_data[$cur_dt])){
		print "Found no data in clickhouse on $cur_dt, skipping.\n";
                $current_date->modify('+1 day');
                continue;
	    }
	    $dt=$current_date->format('Y-m-d');
	    $sql="select adate  as dt, count(1) as total  from hft_db_data.angel_nse_iv_data where  date(adate)='$dt' group by 1 order by adate";
	    #print($sql."\n");
	    $click_state=$click_db->select($sql);
	    $tres=$click_state->rows();
	    $arr=array();
	    if($tres){
		    foreach($tres as $k=>$v){
			    $arr[$v['dt']]=$v['total'];
		    }
	    }
		#print_r($arr);exit;
            $current_time = clone $current_date;
            $current_time->setTime(9, 16);
            
            // Check each minute until 15:29
            while ($current_time->format('H:i') <= "15:29") {
                $date_str = $current_time->format('Y-m-d H:i:s');
		#print "Going for ".$date_str."\n";		
                if(!isset($arr[$date_str]) || $arr[$date_str] < 150){
			print "Missing or Less data for ".$date_str."\n";		
	                #$missing_dates[] = $date_str;
			$mqtt->publish("mqtt_sub_channel",json_encode(array('date' => $date_str)), 0);
				}
                $current_time->modify('+1 minute');
	    }
            $current_date->modify('+1 day');
	}
	}
        
        #return $missing_dates;
    }

	function get_missing_iv_dates_click($click_db, $redis)
    {
		$broker = 'localhost';      // Replace with your MQTT broker address
		$port = 1883;               // Default MQTT port
		$clientId = 'phppub_' . uniqid();
		$mqtt = new \PhpMqtt\Client\MqttClient($broker, $port, $clientId);
		$mqtt->connect();
		
		$sql="select date(adate) as dt ,count(1) as ct from hft_db_data.angel_nse_indexes_1min where toYear(adate)>2020 and nse_symbol='NIFTY' group by 1";
		$click_state=$click_db->select($sql);
		$tres=$click_state->rows();
		$clk_data=array();
		foreach($tres as $k=>$v){
			$clk_data[$v['dt']] = $v['ct'];
		}
		$sql="select date(adate) as dt ,count(1) as ct from hft_db_data.angel_nse_iv_data where toYear(adate)>2020 and nse_symbol='NIFTY' group by 1";
		$click_state=$click_db->select($sql);
		$tres=$click_state->rows();
		$sm_data=array();
		foreach($tres as $k=>$v){
			$sm_data[$v['dt']] = $v['ct'];
		}
		print "Check Dates";

		foreach($clk_data as $k=>$v){
			if(isset($sm_data[$k])){
				continue;
			}
			print("Missing Date : $k\n");
			#continue;
			$start_date = new DateTime("$k 09:16:00");
			$current_time = clone $start_date;
			$current_time->setTime(9, 16);
			while ($current_time->format('H:i') <= "15:29") {
				$date_str = $current_time->format('Y-m-d H:i:s');
				#$missing_dates[] = $date_str;
				#$mqtt->publish("mqtt_sub_channel",json_encode(array('date' => $date_str)), 0);
				$current_time->modify('+1 minute');
			}
		}
    }
    	
    function get_iv_straddle_stocks_list($click_db, $redis)
    {
		$dt='UPPER(DATE_FORMAT(NOW(), "%d%b%Y"))';
		$dt1=date("Y-m-d");
		#$dt="'25OCT2024'";
		$dt1="2025-01-09";
		
		#$sql="select distinct(script_name) as script_name,script_expiry,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st_NSE,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%y%b')) AS st_BSE from angel_script_list where exchange IN('NFO','BFO') and script_type='OPTIDX' and script_expiry=$dt UNION ALL (select distinct(script_name) as script_name,script_expiry,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st_NSE,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%y%b')) AS st_BSE from angel_script_list where exchange IN('NFO','BFO') and script_type='OPTIDX' and script_name='NIFTY' order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 1)";
		#print($sql."\n");

		#$res=$this->db->query($sql);
		#$result=$res->result_array();
		#if(!$result){
	#		print "No Strikes for this expiry.\n";
#		}

		$script=array();
		$script['NIFTY']=array('script_name' => 'NIFTY', 'exch' => 'NSE', 'script_code' => 99926000, 'script_lot' => 50, 'num_strike' => 20, 'opt_exch' => 'NFO');
		#$script['BANKNIFTY']=array('script_name' => 'BANKNIFTY','exch' => 'NSE', 'script_code' => 99926009, 'script_lot' => 100, 'num_strike' => 20,'opt_exch' => 'NFO');
		#$script['FINNIFTY']=array('script_name' => 'FINNIFTY','exch' => 'NSE', 'script_code' => 99926037, 'script_lot' => 50, 'num_strike' => 20,'opt_exch' => 'NFO');
		#$script['SENSEX']=array('script_name' => 'SENSEX','exch' => 'BSE', 'script_code' => 99919000, 'script_lot' => 100, 'num_strike' => 40,'opt_exch' => 'BFO');
		#$script['BANKEX']=array('script_name' => 'BANKEX','exch' => 'BSE', 'script_code' => 99919012, 'script_lot' => 100, 'num_strike' => 20,'opt_exch' => 'BFO');
		foreach($script as $val){
			$sql="select distinct(script_name) as script_name,script_expiry,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st_NSE,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%y%b')) AS st_BSE from angel_script_list where exchange IN('NFO','BFO') and script_type='OPTIDX' and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$dt1') >=0 and script_name='".$val['script_name']."' order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 5";
			print("going for ".$val['script_name']."\n");
			$res=$this->db->query($sql);
			$strikes_arr=$res->result_array();
			print_r($strikes_arr);
			$settings=$script[$val['script_name']];
			if(!$settings){
				continue;
			}
			$msg = "Found Open=Low in.";
			$cur_index=$val['script_name'];
			
			$sql="select nse_symbol,close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$cur_index' order by adate desc limit 1";
			print($sql."\n");
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			if(!$tres){
				continue;
			}
			$close=$tres[0]['close'];
			print($close."\n\n");
			foreach($strikes_arr as $k1=>$v1){
				$nearestStrikes = $this->getNearestStrikes_Straddle($close,$cur_index, $v1['st_NSE'], $settings['script_lot'], $settings['num_strike'],$settings['exch']);
				$strks=implode("','",$nearestStrikes);
				#$strks="NIFTY26SEP2425900CE";
				if($val['script_name'] == "NIFTY"){
					$sql="select * from angel_script_list where exchange='".$settings['opt_exch']."' and script_name='$cur_index' and script_code in ('$strks')";
				}else{

					$sql="select * from angel_script_list where exchange='".$settings['opt_exch']."' and script_name='$cur_index' and script_expiry=".$dt." and script_code in ('$strks')";
				}
				print($sql."\n");
				$res=$this->db->query($sql);
				$result=$res->result_array();
				foreach($result as $k=>$v){
					print "Going for $cur_index => ".$v['script_code']."\n";
					$redis->rpush("HFTP_P1_JOB_QUEUE", $str);
					$j=array("action" => "fetch_angel_data", "exchange" => $v["exchange"], "symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "interval" => "ONE_MINUTE", "fromdate" => $dt1." 09:00", "todate" => $dt1." 15:30", "return_params" => array("symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "action" => "process_data_jobs", "target_tablename" => "tmp_angel_daily_options_data"));
					$json=json_encode($j);
					$redis->rpush("HFTP_P1_JOB_QUEUE", $json);
				}
			}
		}
	}

    function get_shrikant_stocks_list($click_db, $redis)
    {
	    	#sleep(5);
		$dt='UPPER(DATE_FORMAT(NOW(), "%d%b%Y"))';
		$dt1=date("Y-m-d");
		#$dt="'25OCT2024'";
		#$dt1="2025-01-24";
		
		$sql="select distinct(script_name) as script_name,script_expiry,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st_NSE,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%y%b')) AS st_BSE from angel_script_list where exchange IN('NFO','BFO') and script_type='OPTIDX' and script_expiry=$dt UNION ALL (select distinct(script_name) as script_name,script_expiry,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st_NSE,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%y%b')) AS st_BSE from angel_script_list where exchange IN('NFO','BFO') and script_type='OPTIDX' and script_name='NIFTY' and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$dt1') >=0  order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 1)";
		print($sql."\n");

		$res=$this->db->query($sql);
		$result=$res->result_array();
		if(!$result){
			print "No Strikes for this expiry.\n";
		}

		$script=array();
		$script['NIFTY']=array('script_name' => 'NIFTY', 'exch' => 'NSE', 'script_code' => 99926000, 'script_lot' => 50, 'num_strike' => 20, 'opt_exch' => 'NFO');
		$script['BANKNIFTY']=array('script_name' => 'BANKNIFTY','exch' => 'NSE', 'script_code' => 99926009, 'script_lot' => 100, 'num_strike' => 20,'opt_exch' => 'NFO');
		$script['FINNIFTY']=array('script_name' => 'FINNIFTY','exch' => 'NSE', 'script_code' => 99926037, 'script_lot' => 50, 'num_strike' => 20,'opt_exch' => 'NFO');
		$script['SENSEX']=array('script_name' => 'SENSEX','exch' => 'BSE', 'script_code' => 99919000, 'script_lot' => 100, 'num_strike' => 40,'opt_exch' => 'BFO');
		$script['BANKEX']=array('script_name' => 'BANKEX','exch' => 'BSE', 'script_code' => 99919012, 'script_lot' => 100, 'num_strike' => 20,'opt_exch' => 'BFO');
		foreach($result as $val){
			print("going for ".$val['script_name']."\n");
			$settings=$script[$val['script_name']];
			if(!$settings && $val['script_name'] != "NIFTY"){
				continue;
			}
			$msg = "Found Open=Low in.";
			$cur_index=$val['script_name'];
			
			$sql="select nse_symbol,close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$cur_index' order by adate desc limit 1";
			print($sql."\n");
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			if(!$tres){
				continue;
			}
			$close=$tres[0]['close'];
			print($close."\n\n");
			$nearestStrikes = $this->getNearestStrikes_S($close,$cur_index, $val['st_'.$settings['exch']], $settings['script_lot'], $settings['num_strike'],$settings['exch']);
			$strks=implode("','",$nearestStrikes);
			if($val['script_name'] == "NIFTY"){
				$sql="select * from angel_script_list where exchange='".$settings['opt_exch']."' and script_name='$cur_index' and script_code in ('$strks')";
			}else{

				$sql="select * from angel_script_list where exchange='".$settings['opt_exch']."' and script_name='$cur_index' and script_expiry=".$dt." and script_code in ('$strks')";
			}
			print($sql."\n");
			$res=$this->db->query($sql);
			$result=$res->result_array();
			foreach($result as $k=>$v){
				print "Going for $cur_index => ".$v['script_code']."\n";
				$j=array("action" => "fetch_angel_data", "exchange" => $v["exchange"], "symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "interval" => "ONE_MINUTE", "fromdate" => $dt1." 09:00", "todate" => $dt1." 15:30", "return_params" => array("symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "action" => "process_data_jobs", "target_tablename" => "tmp_angel_daily_options_data"));
				$json=json_encode($j);
				$redis->rpush("HFTP_P1_JOB_QUEUE", $json);
			}
			sleep(10);
			foreach($result as $k=>$v){
				$sql="SELECT * FROM tmp_angel_daily_options_data where angel_symbol='".$v['script_code']."' and date(adate)='$dt1' order by adate asc LIMIT 1";
				print($sql."\n");
				$res=$this->db->query($sql);
				$data=$res->result_array();
				if($data && $data[0]['open'] == $data[0]['low']){
					$msg.="\n".$v['script_code']." at time ".$data[0]['adate'];
					print "\nFound Candle => ".$v['script_code']." at time ".$data[0]['adate']."\n";
				}
			}
			#print($msg);exit;
			if($msg != "Found Open=Low in."){
				$redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "ALERTS", "msg" => $msg, "users" => array(194097198,2136241212,937296665))));
				system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/send_alert_telegram.php >> /tmp/cron_logs & ");
			}
		}
    }

	function get_iv_strategy_list_delayed($click_db, $redis)
	{
		$dt='UPPER(DATE_FORMAT(NOW(), "%d%b%Y"))';
		$dt1=date("Y-m-d");
		#$dt="'25OCT2024'";
		#$dt1="2024-10-25";

		$script=array();
		$script['NIFTY']=array('script_name' => 'NIFTY', 'exch' => 'NSE', 'script_code' => 99926000, 'script_lot' => 50, 'num_strike' => 20, 'opt_exch' => 'NFO');
		$key_name="IV_NUMBERS_".time();

		foreach($script as $k=>$val){
			print("going for ".$k."\n");
			$settings=$val;
			$cur_index=$k;
			
			$sql="select distinct(script_name) as script_name,script_expiry,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st_NSE,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%y%b')) AS st_BSE from angel_script_list where exchange IN('NFO','BFO')  and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$dt1') >=0 and script_type='OPTIDX' and script_name='".$k."' order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 5";
		
			print($sql."\n");

			$res=$this->db->query($sql);
			$result=$res->result_array();
			if(!$result){
				print "No expiry found.\n";
				continue;
			}
			foreach($result as $k1=>$v1){
				$j=array("action" => "fetch_angel_api_data", "call_url" => "getgreeksdata", "expirydate" => $v1["script_expiry"], "name" => $k, "return_params" => array("action" => "process_data_jobs_iv_delayed","key_name" => $key_name, "target_tablename" => "angel_daily_greeks_data"));

				$json=json_encode($j);
				$redis->rpush("HFTP_P1_JOB_QUEUE", $json);
			}
			#sleep(10);
			#$this->push_iv_data_to_sheet($click_db,$k, $result[0]["script_expiry"]);
		}
	}

	function get_iv_strategy_list($click_db, $redis)
    {
		$dt='UPPER(DATE_FORMAT(NOW(), "%d%b%Y"))';
		$dt1=date("Y-m-d");
		#$dt="'25OCT2024'";
		#$dt1="2024-10-25";
		

		
		$script=array();
		$script['NIFTY']=array('script_name' => 'NIFTY', 'exch' => 'NSE', 'script_code' => 99926000, 'script_lot' => 50, 'num_strike' => 20, 'opt_exch' => 'NFO');
		
		foreach($script as $k=>$val){
			print("going for ".$k."\n");
			$settings=$val;
			$cur_index=$k;
			
			$sql="select distinct(script_name) as script_name,script_expiry,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st_NSE,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%y%b')) AS st_BSE from angel_script_list where exchange IN('NFO','BFO') and script_type='OPTIDX' and script_name='".$k."' order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 1";
		
			print($sql."\n");

			$res=$this->db->query($sql);
			$result=$res->result_array();
			if(!$result){
				print "No expiry found.\n";
				continue;
			}

			$j=array("action" => "fetch_angel_api_data", "call_url" => "getgreeksdata", "expirydate" => $result[0]["script_expiry"], "name" => $k, "return_params" => array("action" => "process_data_jobs_iv", "target_tablename" => "angel_daily_greeks_data"));

			$json=json_encode($j);
			$redis->rpush("HFTP_P1_JOB_QUEUE", $json);
			#sleep(10);
			#$this->push_iv_data_to_sheet($click_db,$k, $result[0]["script_expiry"]);
		}
	}

    function push_iv_data_to_sheet($click_db, $k, $exp)
    {
	    $sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$k' order by adate desc limit 1";
	    $click_state=$click_db->select($sql); 
	    $tres=$click_state->rows();
	    $ltp=$tres[0]['close'];

	    $nearestStrikes = $this->getNearestStrikesBare($ltp, $k, $exp, 50, 6);
	    $strikes=implode("','",$nearestStrikes);
	 #print($strikes);
	    $sql="SELECT * FROM angel_daily_greeks_data where angel_symbol='$k' order by adate desc limit 1";
	    #print($sql."\n");
	    $res=$this->db->query($sql);
	    $data=$res->result_array();
	    $adate=$data[0]['adate'];
	    $headers=array();
	    $headers[]=array("script" => $k,"expiry" => $data[0]['expiry'], "last_update" => $adate, "ltp" => $ltp);

	    $sql="SELECT * FROM angel_daily_greeks_data where angel_symbol='$k' and adate='$adate' and strike_price in ('$strikes')";
	    #print($sql."\n");exit;
	    $res=$this->db->query($sql);
	    $data=$res->result_array();
	    $final=array();
	    foreach($data as $k1=>$v1){
		    $final[$v1['angel_symbol']."_".$v1['expiry']."_".$v1['strike_price']][$v1['option_type']]=$v1;
	    }
	    foreach($final as $k1=>$v1){
		    if(!$v1['CE']){
			    $final[$k1]['CE']=array('delta' => 0,'gamma' => 0,'theta' => 0, 'vega' => 0, 'imp_v' => 0, 'total_traded_qty' => 0);
		    }
		    if(!$v1['PE']){
			    $final[$k1]['PE']=array('delta' => 0,'gamma' => 0,'theta' => 0, 'vega' => 0, 'imp_v' => 0, 'total_traded_qty' => 0);
		    }
	    }
	    #print_r($final);
	    $excel_data=array();
	    foreach($final as $k1=>$v1){
		    $strike_price=$v1['CE']['strike_price'];
		    if(!$strike_price){
			    $strike_price=$v1['PE']['strike_price'];
		    }
		    $excel_data[] = array("delta_ce" => $v1['CE']['delta'],"gamma_ce" => $v1['CE']['gamma'],"theta_ce" => $v1['CE']['theta'],"vega_ce" => $v1['CE']['vega'],"iv_ce" => $v1['CE']['imp_v'], "volume_ce" => $v1['CE']['total_traded_qty'], "strike_price" => $strike_price,"delta_pe" => $v1['PE']['delta'],"gamma_pe" => $v1['PE']['gamma'],"theta_pe" => $v1['PE']['theta'],"vega_pe" => $v1['PE']['vega'],"iv_pe" => $v1['PE']['imp_v'],"volume_pe" => $v1['PE']['total_traded_qty']);
	    }
	    if($excel_data){
		    $this->push_to_gsheet($headers,"1dkLlkqUKOl7sHR7XswzjYr_5qvnirQ0Klq8suMcUL4s","IV_Details!A2");
		    $this->push_to_gsheet($excel_data,"1dkLlkqUKOl7sHR7XswzjYr_5qvnirQ0Klq8suMcUL4s","IV_Details!A5");
	    }
    }

	
    function push_iv_data_to_sheet_delayed($click_db, $redis, $k, $exp)
    {

		$excel_data = array();

		$excel_data[] = array(0 => 'Index', 1 => 'Prev Close', 2 => 'Spot', 3 => "Futures", 4 => "Strike Price", 5 => "Previous VIX" , 6 => "Current VIX", 7 => "Last Updated");

		$sql="select date(adate) as dt,count(1) from hft_db_data.angel_nse_indexes_1min group by 1 order by 1 desc limit 2";
		$click_state=$click_db->select($sql); 
	    $tres=$click_state->rows();
		$prev_dt=$tres[1]['dt'];
		$current_dt=$tres[0]['dt'];

		$sql="select distinct(script_name) as script_name,script_expiry, datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$prev_dt') as edays, datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$current_dt') as edays1, UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%e %b %Y')) as sm_exp,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st_NSE,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%y%b')) AS st_BSE from angel_script_list where exchange IN('NFO','BFO') and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$current_dt') >=0 and script_type='OPTIDX' and script_name='".$k."' order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 5";
		print($sql."\n");
		$res=$this->db->query($sql);
		$expiries=$res->result_array();


		$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$k' order by adate desc limit 1";
		#print($sql);
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$ltp=$tres[0]['close'];
		$atm_price=$this->getATMPrice($ltp, 50);
		#if($redis->setnx("NIFTY_ATM_STRIKE",$atm_price)){
		#	$redis->expire("NIFTY_ATM_STRIKE",43200);
		#}else{
		#	$atm_price=$redis->get("NIFTY_ATM_STRIKE");
		#}

		$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$k' and date(adate)='$prev_dt' order by adate desc limit 1";
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$prev_close=$tres[0]['close'];


		$sql="select script_token from angel_script_list where script_name='$k' and script_type='FUTIDX' order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 1";
		$res=$this->db->query($sql);
		$data=$res->result_array();
		$fut_code=$data[0]['script_token'];

		$sql="select adate,close from angel_daily_equity_data_mem where angel_script_code ='$fut_code' order by 1 desc limit 1";
		$res=$this->db->query($sql);
		$data=$res->result_array();
		$fut=$data[0]['close'];


		$sql="select sum(imp_v)/2 as iv_val from angel_daily_greeks_data where adate >= '$current_dt 00:00:00' and adate < date_add('$current_dt 00:00:00', INTERVAL 1 day) and angel_symbol='".$k."' and expiry='".$expiries[0]['script_expiry']."' and strike_price='".$atm_price."' and adate != '$current_dt 09:15:00'  group by adate,strike_price";
		$res=$this->db->query($sql);
		#print("\n".$sql);exit;
		$data=$res->result_array();
		if($data){
			[$iv_open, $iv_high, $iv_low, $iv_close] = $this->getOHLC($data, 'iv_val');
		}

		$sql="select adate,sum(close) as close from tmp_angel_daily_options_data where angel_symbol LIKE '".$k.$expiries[0]['st_NSE'].$atm_price."%' and date(adate)='$current_dt' group by adate order by adate";
		$res=$this->db->query($sql);
		#print("\n".$sql);exit;
		$data=$res->result_array();
		[$std_open, $std_high, $std_low, $std_close] = $this->getOHLC($data, 'close');

		$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$prev_dt."' order by adate desc limit 1";
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$ivx_prev=$tres[0]['close'];

		$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$current_dt."' order by adate desc limit 1";
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$ivx_current=$tres[0]['close'];
		
		$excel_data[] = array(0 => 'Nifty', 1 => $prev_close, 2 => $ltp, 3 => $fut, 4 => $atm_price, 5 => $ivx_prev , 6 => $ivx_current, 7 => date("Y-m-d H:i:s"));
		$excel_data[] = array();
		$excel_data[] = array(0 => 'Open IV', 1 => 'High IV', 2 => 'Low IV', 3 => 'Close', 4 => '', 5 => 'Open', 6 => 'High' ,  7 => 'Low' , 8 => 'Close');
		$excel_data[] = array(0 => $iv_open, 1 => $iv_high, 2 => $iv_low, 3 => $iv_close , 4 => '', 5 => $std_open, 6 => $std_high ,  7 => $std_low , 8 => $std_close);
		$excel_data[] = array();
		#$excel_data[] = array(0 => 'Preious VIX', 1 => $ivx_prev, 2 => '', 3 => '', 4 => 'Current VIX', 5 => $ivx_current);
		$excel_data[] = array(0 => 'Expiry', 1 => 'IV', 2 => 'Forward IV', 4 => 'Current IV', 5 => 'Compare');
		

		foreach($expiries as $val)
		{
			$sql="select * from hft_db_data.angel_nse_iv_data where nse_symbol='".$k."' and symbol_expiry='".$val['sm_exp']."' and strike_price='".$atm_price."' and adate = '$prev_dt 15:29:00'";
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			print "python3.9 /data/www/custom_websites/hft_bot/python_scripts/prod_scripts/greep_calculator.py --sp ".$tres[0]['spot']." --strike ".$tres[0]['strike_price']." --rate 0 --days ".$val['edays']." --callPrice ".$tres[0]['call_ltp']." --putPrice ".$tres[0]['put_ltp'];

			$iv_val = shell_exec("python3.9 /data/www/custom_websites/hft_bot/python_scripts/prod_scripts/greep_calculator.py --sp ".$tres[0]['spot']." --strike ".$tres[0]['strike_price']." --rate 0 --days ".$val['edays']." --callPrice ".$tres[0]['call_ltp']." --putPrice ".$tres[0]['put_ltp']);
			if(!isset($iv_val)){
				$iv_val=0;
			}
			$fiv_val = shell_exec("python3.9 /data/www/custom_websites/hft_bot/python_scripts/prod_scripts/greep_calculator.py --sp ".$tres[0]['spot']." --strike ".$tres[0]['strike_price']." --rate 0 --days ".$val['edays1']." --callPrice ".$tres[0]['call_ltp']." --putPrice ".$tres[0]['put_ltp']);
			if(!isset($fiv_val)){
				$fiv_val=0;
			}
			$sql="select sum(imp_v)/2 as iv_val from angel_daily_greeks_data where adate >= '$current_dt 00:00:00' and adate < date_add('$current_dt 00:00:00', INTERVAL 1 day) and angel_symbol='".$k."' and expiry='".$val['script_expiry']."' and strike_price='".$atm_price."' group by adate order by adate desc limit 1";
			print("\n$sql");
			$res=$this->db->query($sql);
			$data=$res->result_array();
			$iv_val_t=$data[0]['iv_val'];
			if(!isset($iv_val_t)){
				$iv_val_t=0;
			}
			$cmp_val='Slight Change';
			if(($iv_val_t - $iv_val) > 0.5){
				$cmp_val = "High";
			}elseif(($iv_val_t - $iv_val) < 0.5)
			{
				$cmp_val = "Low";
			}
			$excel_data[] = array(0 => $val['script_expiry'], 1 => $iv_val, 2 => $fiv_val, 4 => $iv_val_t, 5 => $cmp_val);
		}
		$excel_data[] = array();
		$excel_data[] = array();
		$excel_data[] = array(0 => 'Historical Values');
		$excel_data[] = array(0 => 'India VIX', 1 => 'Day', 2 => 'Date', 3 => 'IV Range', 4 => 'Straddle Range');

		$sql="select *,date(adate) as dt,toHour(adate) as hr, formatDateTime(adate,'%W') as Week,dateDiff('day',adate, parseDateTimeBestEffort(symbol_expiry)) as edays from hft_db_data.angel_nse_iv_data where nse_symbol='NIFTY' and abs(strike_price-spot) <= 25 and formatDateTime(toDate(adate),'%W') = formatDateTime(toDate(now64()),'%W') and toHour(adate)=9  order by adate desc,parseDateTimeBestEffort(symbol_expiry) asc limit 20;";
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$final_arr=array();
		foreach($tres as $k1=>$v1)
		{
			if(!isset($final_arr[$v1['dt']])){
				$final_arr[$v1['dt']][9]=$v1;
				$sql="select *,dateDiff('day',adate, parseDateTimeBestEffort(symbol_expiry)) as edays from hft_db_data.angel_nse_iv_data  where nse_symbol='NIFTY' and symbol_expiry='".$v1['symbol_expiry']."' and date(adate)='".$v1['dt']."' and toHour(adate)=15 and strike_price='".$v1['strike_price']."'";
				$click_state=$click_db->select($sql); 
				$tres=$click_state->rows();
				$final_arr[$v1['dt']][15]=$tres[0];
			}
		}

		foreach($final_arr as $k1=>$v1)
		{
			$date=$k1;
			$week=$v1[9]['Week'];		
			$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$k1."' order by adate desc limit 1";
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			$ivx_close=$tres[0]['close'];
			$sql="select open from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$k1."' order by adate asc limit 1";
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			$ivx_open=$tres[0]['open'];
			$start_iv=$this->calculateIVValue($v1[9]['spot'], $v1[9]['strike_price'], 0, $v1[9]['edays'], $v1[9]['call_ltp'], $v1[9]['put_ltp']);
			$end_iv=$this->calculateIVValue($v1[15]['spot'], $v1[15]['strike_price'], 0, $v1[15]['edays'], $v1[15]['call_ltp'], $v1[15]['put_ltp']);
			$std_start=$v1[9]['call_ltp']+$v1[9]['put_ltp'];
			$std_end=$v1[15]['call_ltp']+$v1[15]['put_ltp'];

			$excel_data[] = array(0 => $ivx_open.' => '.$ivx_close, 1 => $week, 2 => $date, 3 => $start_iv.' => '.$end_iv, 4 => $std_start.' => '.$std_end);

		}

		$sql="select adate, strike_price, symbol_expiry,round(call_ltp+put_ltp) as std, date(adate) as dt, toHour(adate) as h  from hft_db_data.angel_nse_iv_data where date(adate) in (select date(adate) as dt from hft_db_data.angel_nse_iv_data group by 1 order by 1 desc limit 2) and strike_price=$atm_price order by parseDateTimeBestEffort(symbol_expiry) asc, adate asc";
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$tmp_arr=array();
		$dt_arr=array();
		foreach($tres as $k1=>$v1){
			$tmp_arr[$v1['symbol_expiry']][$v1['dt']][$v1['h']]=$v1;
			if(!isset($dt_arr[$v1['dt']])){
				$dt_arr[$v1['dt']] = $v1['dt'];
			}
		}
		#print_r($tmp_arr);exit;
		$excel_data[] = array();
		$excel_data[] = array(0 => 'Previous Two Days Straddle Values');
		$dt_1 = array_shift($dt_arr);
		$dt_2 = array_shift($dt_arr);
		$excel_data[] = array(0 => 'Expiry '.$atm_price, 1 => $dt_1, 2 => $dt_2, 3 => 'Difference');
		foreach($tmp_arr as $k1=>$v1){
			$excel_data[] = array(0 => $k1, 1 => $v1[$dt_1][15]['std'], 2 => $v1[$dt_2][15]['std'], 3 => round($v1[$dt_1][15]['std']-$v1[$dt_2][15]['std']));
		}

		$sql="select SUBSTRING(angel_symbol, 1, CHAR_LENGTH(angel_symbol) - 2) as exp,sum(close) as close from tmp_angel_daily_options_data where angel_symbol LIKE '$k%$atm_price%' and date(adate)='$prev_dt' and adate like '$prev_dt 15:29%' group by 1";
		$res=$this->db->query($sql);
		print("\n".$sql);
		$data=$res->result_array();
		$tmp_arr=array();
		foreach($data as $k1=>$v1){
			$exp=str_replace(array('NIFTY',$atm_price),'',$v1['exp']);
			$tmp_arr[$exp]['end']=$v1['close'];
		}

		$sql="select SUBSTRING(angel_symbol, 1, CHAR_LENGTH(angel_symbol) - 2) as exp,sum(close) as close from tmp_angel_daily_options_data where angel_symbol LIKE '$k%$atm_price%' and date(adate)='$current_dt' and adate like '$current_dt 09:16%' group by 1";
		print("\n".$sql);
		$res=$this->db->query($sql);
		$data=$res->result_array();
		foreach($data as $k1=>$v1){
			$exp=str_replace(array('NIFTY',$atm_price),'',$v1['exp']);
			$tmp_arr[$exp]['start']=$v1['close'];
		}

		$excel_data[] = array();
		$excel_data[] = array(0 => 'Current Days Straddle Values');
		#print_r($tmp_arr);
		$excel_data[] = array(0 => 'Expiry '.$atm_price, 1 => $prev_dt, 2 => $current_dt, 3 => 'Difference');
		foreach($tmp_arr as $k1=>$v1){
			$st=($v1['start']) ? $v1['start'] : 0;
			$ed=($v1['end']) ? $v1['end'] : 0;
			$excel_data[] = array(0 => $k1, 1 => $ed, 2 => $st, 3 => round($ed-$st));
		}

		#print_r($excel_data);exit;
	    if($excel_data){
		    $this->push_to_gsheet($excel_data,"1dkLlkqUKOl7sHR7XswzjYr_5qvnirQ0Klq8suMcUL4s","IV_New!A1");
	    }
    }

	function show_gsheet_iv_details_values($click_db, $redis)
	{
		$excel_data = array();
		$script="NIFTY";
		$currentTime=new Datetime();
		$cutoffTime = new DateTime('9:17 AM');

		$excel_data[] = array(0 => 'Index', 1 => 'Prev Close', 2 => 'Day Open Spot', 3 => 'Live Spot', 4 => 'Live Future', 5 => 'Synthetic Future' , 6 => 'Last Updated', 7 => 'Prev Close VIX', 8 => 'Open VIX', 9 => 'Current VIX');
		

		$redis_data=$redis->hgetall("HFT_IV_VALUES");
		if(!$redis_data){
			print "Init Values in Redis Missing....exiting.\n";
		}
		$prev_dt=$redis_data['PREV_DT'];
		$current_dt=$redis_data['CURR_DT'];
		$exp_str=$redis_data['EXP_STR'];

		$exp_str_sql="";
		if($exp_str){
			$exp_str_sql=" AND script_expiry IN ($exp_str) ";
		}
		$sql="select distinct(script_name) as script_name,script_expiry, datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$prev_dt') as edays, datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$current_dt') as edays1, UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%e %b %Y')) as sm_exp,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st_NSE,UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%y%b')) AS st_BSE from angel_script_list where exchange IN('NFO','BFO') and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$current_dt') >=0 and script_type='OPTIDX' and script_name='".$script."' $exp_str_sql order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 5";
		print($sql."\n");
		$res=$this->db->query($sql);
		$expiries=$res->result_array();
		
		$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$script' order by adate desc limit 1";
		print("Spot Value : ".$sql."\n");
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$atm_price=$tres[0]['close'];
		$atm_strike=$this->getATMPrice($atm_price, 50);

		if(!$redis_data['OPEN_PRICE']){
			$sql="select open from hft_db_data.angel_nse_indexes_1min where nse_symbol='$script' and date(adate)='$current_dt'  order by adate asc limit 1";
			print("Open Price : ".$sql."\n");
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			$open_price=$tres[0]['open'];
			$redis->hset("HFT_IV_VALUES","OPEN_PRICE",$open_price);
		}else{
			$open_price=$redis_data['OPEN_PRICE'];
		}

		$open_strike=$this->getATMPrice($open_price, 50);

		$prev_close=$redis_data['PREV_CLOSE'];
		$close_diff=($atm_price-$prev_close);
		$close_diff_perct=round(($close_diff*100)/$prev_close,2);
		$fut_code=$redis_data['FUT_TOKEN'];

		$sql="select adate,close from angel_daily_equity_data_mem where angel_script_code ='$fut_code' order by 1 desc limit 1";
		print("Sync Fut => ".$sql."\n");
		$res=$this->db->query($sql);
		$data=$res->result_array();
		$fut=$data[0]['close'];
		$sync_fut_exp=array();
		$sync_fut=0;

		foreach($expiries as $v){
			$tmp_exp_val=$script.$v['st_NSE'].$atm_strike;

			$sql="select * from tmp_angel_daily_options_data where angel_symbol LIKE '$tmp_exp_val%' order by adate desc limit 2";
			print("Sync => ".$sql."\n");
			$res=$this->db->query($sql);
			$data=$res->result_array();
			print_r($data);
			if($sync_fut == 0){
				$sync_fut=$atm_strike+$data[0]['close']-$data[1]['close'];
			}
			$sync_fut_exp[$v['script_expiry']] = $this->getATMPrice($atm_strike+$data[0]['close']-$data[1]['close'],50);
		}

		if(!$redis_data['IVX_PREV_CLOSE']){
			$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$prev_dt."' order by adate desc limit 1";
			print($sql."\n");
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			$ivx_prev=$tres[0]['close'];
			$redis->hset("HFT_IV_VALUES","IVX_PREV_CLOSE",$ivx_prev);
		}else{
			$ivx_prev=$redis_data['IVX_PREV_CLOSE'];
		}

		$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$current_dt."' order by adate desc limit 1";
		print($sql."\n");
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$ivx_current=$tres[0]['close'];
		
		if(!$redis_data['IVX_CURR_OPEN']){
			$sql="select open from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$current_dt."' order by adate asc limit 1";
			print($sql."\n");
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			$ivx_open=$tres[0]['open'];
			$redis->hset("HFT_IV_VALUES","IVX_CURR_OPEN",$ivx_open);
		}else{
			$ivx_open=$redis_data['IVX_CURR_OPEN'];
		}
		if(!$ivx_open){
			$ivx_open=13;
			$ivx_prev=13;
			$ivx_current=13;
		}

		if(!$open_price){
			$open_price=$prev_close;
		}

		$excel_data[] = array(0 => $script, 1 => $prev_close, 2 => $open_price, 3 => $atm_price, 4 => $fut, 5 => $sync_fut , 6 => date("Y-m-d H:i:s"), 7 => $ivx_prev, 8 => $ivx_open, 9 => $ivx_current);
		$excel_data[] = array(0 => "Change Pts", 1 => $close_diff, 2 => $close_diff_perct."%");

		$expiry=array();
		$expiry_mysql=array();
		$tmp_arr=array();
		$exp_mapping=array();
		array_push($tmp_arr,"");
		foreach($expiries as $v){
			$expiry[] = $v['sm_exp'];
			$expiry_mysql[] = $v['script_expiry'];
			$exp_mapping[$v['script_expiry']]=$v['sm_exp'];
			array_push($tmp_arr,$v['sm_exp']);
		}
		$exp = implode("','",$expiry);
		$exp_mysql = implode("','",$expiry_mysql);

		$excel_data[] = array_values($tmp_arr);
		$final_data=array();
		$sql="select *,Upper(formatDateTime(parseDateTimeBestEffort(symbol_expiry),'%d%b%Y')) as expdate from hft_db_data.angel_nse_iv_data_daily where symbol_expiry in ('$exp') and date(adate)='$prev_dt' and strike_price='".$open_strike."' order by symbol_expiry asc";
		print("Prev IV Close => ".$sql."\n");
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		#print_r($sync_fut_exp);
		foreach($tres as $k=>$v){
			#$final_data[$v['symbol_expiry']]['Prev IV Close']=$v['c_iv_val'];
			$final_data[$v['symbol_expiry']]['Prev IV Close']=$redis_data["CIV_".$v['symbol_expiry']];
			$final_data[$v['symbol_expiry']]['Forward IV']=$redis_data["FIV_".$v['symbol_expiry']];
			$final_data[$v['symbol_expiry']]['Open ATM']=$open_strike;
			$final_data[$v['symbol_expiry']]['Current ATM']=$sync_fut_exp[$v['expdate']];

		}
		#print_r($final_data);
		$sql="select expiry,sum(imp_v)/2 as iv_val from angel_daily_greeks_data where adate >= '$current_dt 00:00:00' and adate < date_add('$current_dt 00:00:00', INTERVAL 1 day) and angel_symbol='".$script."' and expiry IN ('".$exp_mysql."') and strike_price='".$atm_strike."' and adate != '$current_dt 09:15:00'  group by adate,expiry,strike_price";
		print("IV HLCO => ".$sql."\n");
		$res=$this->db->query($sql);
		$data=$res->result_array();
		$tmp_arr = array();
		foreach($data as $k=>$v){
			$tmp_arr[$v['expiry']][]=$v;
		}
		if($data){
			foreach($tmp_arr as $k=>$v){
				$redis_key = "resis_iv".md5($exp_mapping[$k]);
				[$iv_open, $iv_high, $iv_low, $iv_close] = $this->getOHLC($v, 'iv_val');
				$redis_iv_open=$redis->get($redis_key."_OPEN");
				$redis_iv_high=$redis->get($redis_key."_HIGH");
				$redis_iv_low=$redis->get($redis_key."_LOW");
				if(isset($redis_iv_open)){
					$final_data[$exp_mapping[$k]]['Open IV']=$redis_iv_open;
				}else{
					$final_data[$exp_mapping[$k]]['Open IV']=$iv_open;
					$redis->set($redis_key."_OPEN", $iv_open);
				}
				if(isset($redis_iv_low) && $redis_iv_low <= $iv_low){
					$final_data[$exp_mapping[$k]]['Low IV']=$redis_iv_low;
				}else{
					$final_data[$exp_mapping[$k]]['Low IV']=$iv_low;
					$redis->set($redis_key."_LOW", $iv_low);
				}
				if(isset($redis_iv_high) && $redis_iv_high > $iv_high){
					$final_data[$exp_mapping[$k]]['High IV']=$redis_iv_high;
				}else{
					$final_data[$exp_mapping[$k]]['High IV']=$iv_high;
					$redis->set($redis_key."_HIGH", $iv_high);
				}
				$final_data[$exp_mapping[$k]]['Current IV']=$iv_close;
			}
		}

		$headers=array('Prev IV Close','Forward IV','BlankLine','Open IV','PDC-O-Diff','Open ATM','BlankLast','High IV','Low IV','Current IV','Current ATM','PDC-C-Diff','Top-C-Diff');
		#print_r($final_data);exit;
		$show_suggest=0;
		foreach($headers as $v){
			if($v=='BlankLine'){
				$date = new DateTime($current_dt);
				$excel_data[] = [ $date->format('jS M')."-Today"];
				continue;
			}
			if($v=='BlankLast'){
				$excel_data[] = [ "Last Updated : ".date("Y-m-d H:i:s")];
				continue;
			}
			$tmp_arr=array();
			if($v == "Prev IV Close"){
				$date = new DateTime($prev_dt);
				array_push($tmp_arr,  $date->format('jS M')."-".$v);
			}else{
				array_push($tmp_arr, $v);
			}

			$st_1_diff=0;
			$st_2_diff=0;
			foreach($expiries as $cnt=>$v1){
				$val=0;
				if($final_data[$v1['sm_exp']][$v]){
					$val=$final_data[$v1['sm_exp']][$v];
				}elseif($v == "PDC-O-Diff"){
					$val=($final_data[$v1['sm_exp']]["Open IV"])-($final_data[$v1['sm_exp']]["Prev IV Close"]);
					if($cnt == 0){
						$tprev_close=$final_data[$v1['sm_exp']]["Prev IV Close"] ?? 1;
						$pct_diff=round((($val*100)/$tprev_close),2);
						$st_1_diff=$pct_diff;
					}elseif($cnt == 1){
						$st_2_diff=$val;
					}elseif($cnt == 2){
						if($st_1_diff > 15 && $st_2_diff < 0.1){
							$show_suggest=1;
						}	
					}
				}elseif($v == "PDC-C-Diff"){
					$val=$final_data[$v1['sm_exp']]["Current IV"]-$final_data[$v1['sm_exp']]["Prev IV Close"];
				}elseif($v == "Top-C-Diff"){
					$val=$final_data[$v1['sm_exp']]["Open IV"]-$final_data[$v1['sm_exp']]["Current IV"];
				}elseif($v == "Forward IV"){
					$val=$final_data[$v1['sm_exp']]["Forward IV"];
				}
					if(!$val){
						$val=0;
					}
				array_push($tmp_arr, $val);
				if($cnt == 2){
					if($show_suggest == 1 && $v == "PDC-O-Diff"){
						array_push($tmp_arr, "");
						array_push($tmp_arr, "ATM Sell - ".$final_data[$expiries[0]['sm_exp']]['Open ATM']." CE/PE");
						array_push($tmp_arr, $expiries[0]['sm_exp']);
					}elseif($show_suggest == 0 && $v == "PDC-O-Diff"){
						array_push($tmp_arr, "");
						array_push($tmp_arr, "");
						array_push($tmp_arr, "");
					}
					if($show_suggest == 1 && $v == "Open ATM"){
						array_push($tmp_arr, "");
						array_push($tmp_arr, "ATM Buy - ".$final_data[$expiries[1]['sm_exp']]['Open ATM']." CE/PE");
						array_push($tmp_arr, $expiries[1]['sm_exp']);
					}elseif($show_suggest == 0 && $v == "Open ATM"){
						array_push($tmp_arr, "");
						array_push($tmp_arr, "");
						array_push($tmp_arr, "");
					}
				}
			}
			#print_r($tmp_arr);
			$excel_data[] = array_values($tmp_arr);
		}

		if ($currentTime < $cutoffTime) {
			$excel_data[] = array();
			$excel_data[] = array(0 => 'Historical Values');
			$excel_data[] = array(0 => 'India VIX', 1 => 'Day', 5 => 'Expiry', 2 => 'Date', 3 => 'IV Range', 4 => 'Straddle Range');

			$sql="select *,date(adate) as dt from hft_db_data.angel_nse_iv_data_daily where nse_symbol='$script' and abs(strike_price-o_spot) <= 25 and (o_ind_vix between ($ivx_open*0.99) AND ($ivx_open*1.01)) and formatDateTime(toDate(adate),'%W') = formatDateTime(toDate('$current_dt'),'%W') ORDER BY adate desc, parseDateTimeBestEffort(symbol_expiry) asc limit 20";
			print("Historocal Values : ".$sql."\n");
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			foreach($tres as $val){
				$excel_data[] = array(0 => $val['o_ind_vix'].' => '.$val['c_ind_vix'], 1 => $val['trade_week'], 5 => $val['symbol_expiry'], 2 => $val['dt'], 3 => $val['o_iv_val'].' => '.$val['c_iv_val'], 4 => $val['o_call_ltp']+$val['o_put_ltp'].' => '.$val['c_call_ltp']+$val['c_put_ltp']);
			}
		}
		#print_r($excel_data);exit;
		if($excel_data){
		    $this->push_to_gsheet($excel_data,"1dkLlkqUKOl7sHR7XswzjYr_5qvnirQ0Klq8suMcUL4s","IV_Version2!A1");
		}

	}

    	function show_gsheet_iv_next_day_plan($click_db, $redis)
	{
		$script="NIFTY";
		$current_dt= date('Y-m-d');
		$tomorrow_dt= date('Y-m-d', strtotime('+1 day'));

		$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$current_dt."' order by adate desc limit 1";
		print($sql."\n");
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$ivx_open=$tres[0]['close'];

		$excel_data[] = array();
		$excel_data[] = array(0 => 'Trade Plan for Tomorrow.');
		$excel_data[] = array(0 => 'India VIX', 1 => 'Day', 5 => 'Expiry', 2 => 'Date', 3 => 'IV Range', 4 => 'Straddle Range');

		$sql="select *,date(adate) as dt from hft_db_data.angel_nse_iv_data_daily where nse_symbol='$script' and abs(strike_price-o_spot) <= 25 and (o_ind_vix between ($ivx_open*0.99) AND ($ivx_open*1.01)) and formatDateTime(toDate(adate),'%W') = formatDateTime(toDate('$tomorrow_dt'),'%W') ORDER BY adate desc, parseDateTimeBestEffort(symbol_expiry) asc limit 20";
		print("Future Data SQL : ".$sql."\n");
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		foreach($tres as $val){
			$excel_data[] = array(0 => $val['o_ind_vix'].' => '.$val['c_ind_vix'], 1 => $val['trade_week'], 5 => $val['symbol_expiry'], 2 => $val['dt'], 3 => $val['o_iv_val'].' => '.$val['c_iv_val'], 4 => $val['o_call_ltp']+$val['o_put_ltp'].' => '.$val['c_call_ltp']+$val['c_put_ltp']);
		}
		#print_r($excel_data);exit;
		if($excel_data){
			$this->push_to_gsheet($excel_data,"1dkLlkqUKOl7sHR7XswzjYr_5qvnirQ0Klq8suMcUL4s","IV_Version2!A42");
		}
	}

	function show_gsheet_iv_straddle_values($click_db, $redis)
	{
		$excel_data = array();
		$script="NIFTY";
		error_reporting(E_ALL);

		$sql="select distinct(date(adate)) as dt,symbol_expiry, formatDateTime(parseDateTimeBestEffort(symbol_expiry),'%Y%m%d') as exp from hft_db_data.angel_nse_iv_data_daily order by adate, exp asc";
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();

		$data=array();
		foreach($tres as $k=>$v){
			$data[$v['dt']][$v['exp']]=$v['symbol_expiry'];
		}
		$prev_exp_diff=array();
		$prev_iv_diff=array();
		#print_r($data);exit;
		foreach($data as $k=>$v)
		{
			$expiries=array_keys($v);
			$exp = $this->getExpiriesForToday($expiries, date("Y-m-d",strtotime($k)), date("Y-m",strtotime($k)));
			$fexp = array();
			foreach($exp as $v1){
				$fexp[]=$v[$v1];
			}
			$exp_str=implode("','",$fexp);
			$sql="select *, date(adate) as dt from hft_db_data.angel_nse_iv_data_daily where date(adate)='$k' and abs(o_spot-strike_price) <=25 and symbol_expiry in ('".$exp_str."') order by adate asc, formatDateTime(parseDateTimeBestEffort(symbol_expiry),'%Y%m%d') asc";
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			if($tres){
			foreach($tres as $k1=>$v1){
				if(!isset($prev_exp_diff[$v1['symbol_expiry']])){
					$exp_diff=0;
					$iv_diff=0;
				}else{
					$exp_diff=$prev_exp_diff[$v1['symbol_expiry']] - ($v1['o_call_ltp']+$v1['o_put_ltp']);
					$iv_diff=$prev_iv_diff[$v1['symbol_expiry']]-$v1['o_iv_val'];
				}
				$excel_data[] = array(0 => $v1['trade_week'], 1 => $v1['dt'], 2 => $v1['symbol_expiry'], 3 => $v1['o_ind_vix'], 4 => $v1['c_ind_vix'], 5 => $v1['o_call_ltp']+$v1['o_put_ltp'], 6 => $v1['c_call_ltp']+$v1['c_put_ltp'], 7 => ($v1['o_call_ltp']+$v1['o_put_ltp'])-($v1['c_call_ltp']+$v1['c_put_ltp']) , 8 => $exp_diff, 9 => $v1['o_iv_val'] , 10 => $v1['c_iv_val'] , 11 => $v1['o_iv_val']-$v1['c_iv_val'], 12 => $iv_diff);
				$prev_exp_diff[$v1['symbol_expiry']]=$v1['c_call_ltp']+$v1['c_put_ltp'];
				$prev_iv_diff[$v1['symbol_expiry']]=$v1['c_iv_val'];
			}
			$excel_data[] = array();
			}
		}
		#print_r($excel_data);
		if($excel_data){
		    $this->push_to_gsheet($excel_data,"1dkLlkqUKOl7sHR7XswzjYr_5qvnirQ0Klq8suMcUL4s","Straddle_Data!A3");
		}
	}

	function process_historical_iv_data_sm_bulk($click_db, $redis)
	{
		$script="NIFTY";
		ini_set('memory_limit', '10G');
		$date = new DateTime();
		$date->modify('-2 days');
		$dt=$date->format('Y-m-d'); 
		$year=2024;

		for($i=1;$i<=12;$i++){

		$sql="select *,date(adate) as dt,toHour(adate) as hr, formatDateTime(adate,'%W') as Week,dateDiff('day',adate, parseDateTimeBestEffort(symbol_expiry)) as edays from hft_db_data.angel_nse_iv_data where nse_symbol='".$script."' and abs(strike_price-spot) <= 600 and toYear(adate) = $year and toMonth(adate)=$i  order by adate desc,parseDateTimeBestEffort(symbol_expiry) asc";
		print($sql."\n");
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$final_arr=array();
		foreach($tres as $k1=>$v1)
		{
			$exp=str_replace(" ","_",$v1['symbol_expiry']);
			$rkey=$v1['dt']."_".$exp."_".$v1['strike_price'];
			if(!isset($final_arr[$rkey][$v1['hr']])){
				$final_arr[$rkey][$v1['hr']]=$v1;
			}
		}
		$iv_arr=array();
		foreach($final_arr as $k=>$v){
			$st_dt=$v[9]['dt'];
			if(!isset($st_dt)){
				continue;
			}
			if(count($v) == 1){
				continue;
			}
			$sql="select adate,open, close from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$v[9]['dt']."' order by adate asc";
			#print("$sql\n");
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			$iv_start=$tres[0]['open'];
			$iv_end=$tres[count($tres)-1]['close'];
			
			$values=array("queue_name" => 'HFTP_P3_JOB_QUEUE', 'action' => 'calculate_iv', "adate" => $v[9]['adate'], 'trade_week' => $v[9]['Week'], 'nse_symbol' => $v[9]['nse_symbol'], 'symbol_expiry' => $v[9]['symbol_expiry'], 'strike_price' => $v[9]['strike_price'], 'edays' => $v[9]['edays'], 'o_ind_vix' => $iv_start, 'c_ind_vix' => $iv_end, 'o_spot' => $v[9]['spot'],'o_future' => $v[9]['future'],'o_open' => $v[9]['open'],'o_call_ltp' => $v[9]['call_ltp'], 'o_put_ltp' => $v[9]['put_ltp'], 'c_spot' => $v[15]['spot'],'c_future' => $v[15]['future'],'c_open' => $v[15]['open'],'c_call_ltp' => $v[15]['call_ltp'], 'c_put_ltp' => $v[15]['put_ltp'] );
			#print "Pushing Job\n";
			$redis->rpush("HFTP_P1_JOB_QUEUE", json_encode($values));
		}
		}

	}


	function process_historical_iv_data_sm($click_db, $redis)
	{
		$script="NIFTY";
		ini_set('memory_limit', '10G');
		$date = new DateTime();
		$date->modify('-2 days');
		$dt=$date->format('Y-m-d'); 
		$sql="select *,date(adate) as dt,toHour(adate) as hr, formatDateTime(adate,'%W') as Week,dateDiff('day',adate, parseDateTimeBestEffort(symbol_expiry)) as edays from hft_db_data.angel_nse_iv_data where nse_symbol='".$script."' and abs(strike_price-spot) <= 600 and date(adate) >= '$dt' order by adate desc,parseDateTimeBestEffort(symbol_expiry) asc";
		print($sql."\n");
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$final_arr=array();
		foreach($tres as $k1=>$v1)
		{
			$exp=str_replace(" ","_",$v1['symbol_expiry']);
			$rkey=$v1['dt']."_".$exp."_".$v1['strike_price'];
			if(!isset($final_arr[$rkey][$v1['hr']])){
				$final_arr[$rkey][$v1['hr']]=$v1;
			}
		}
		#print(count($final_arr));exit;
		$iv_arr=array();
		foreach($final_arr as $k=>$v){
			$st_dt=$v[9]['dt'];
			if(!isset($st_dt)){
				continue;
			}
			if(count($v) == 1){
				continue;
			}
			$sql="select adate,open, close from hft_db_data.angel_nse_indexes_1min where nse_symbol='INDIA VIX' and date(adate)='".$v[9]['dt']."' order by adate asc";
			#print("$sql\n");
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			$iv_start=$tres[0]['open'];
			$iv_end=$tres[count($tres)-1]['close'];
			
			$values=array("queue_name" => 'HFTP_P3_JOB_QUEUE', 'action' => 'calculate_iv', "adate" => $v[9]['adate'], 'trade_week' => $v[9]['Week'], 'nse_symbol' => $v[9]['nse_symbol'], 'symbol_expiry' => $v[9]['symbol_expiry'], 'strike_price' => $v[9]['strike_price'], 'edays' => $v[9]['edays'], 'o_ind_vix' => $iv_start, 'c_ind_vix' => $iv_end, 'o_spot' => $v[9]['spot'],'o_future' => $v[9]['future'],'o_open' => $v[9]['open'],'o_call_ltp' => $v[9]['call_ltp'], 'o_put_ltp' => $v[9]['put_ltp'], 'c_spot' => $v[15]['spot'],'c_future' => $v[15]['future'],'c_open' => $v[15]['open'],'c_call_ltp' => $v[15]['call_ltp'], 'c_put_ltp' => $v[15]['put_ltp'] );
			#print "Pushing Job\n";
			$redis->rpush("HFTP_P1_JOB_QUEUE", json_encode($values));
		}


	}

	function calculateIVValue($spot, $strike_price, $rate, $days, $call_price, $put_price)
	{
		#print "\n$spot, $strike_price, $rate, $days, $call_price, $put_price";
		if($days == 0){
			$days=1;
		}
		$iv_val = shell_exec("python3.9 /data/www/custom_websites/hft_bot/python_scripts/prod_scripts/greep_calculator.py --sp ".$spot." --strike ".$strike_price." --rate $rate --days ".$days." --callPrice ".$call_price." --putPrice ".$put_price);
		if(!isset($iv_val)){
			$iv_val=0;
		}
		return number_format((float)$iv_val, 2, '.', '');
	}

	function getOHLC($arr, $k1)
	{
		#print_r($arr);exit;
		$tmp_arr=array();
		foreach($arr as $k=>$v){
			$tmp_arr[] = $v[$k1];
		}
		return [$tmp_arr[0],max($tmp_arr), min($tmp_arr),$tmp_arr[count($arr)-1]]; 
	}

	
    function get_bb_trades_backtest($click_db, $redis) {
        $start_date = '2025-03-11';
        $end_date = '2025-03-28';
        $trades = array();
        $dogi_levels = array(); // Array to store dogi levels for each strike

        // Iterate through each day
        $current_date = new DateTime($start_date);
        $end = new DateTime($end_date);
        
        while ($current_date <= $end) {
            $date = $current_date->format('Y-m-d');
            
            // Reset dogi levels for new day
            $dogi_levels = array();
            
            // Get all strike prices for the day
            $sql = "SELECT DISTINCT angel_symbol FROM angel_daily_options_data_5m 
                   WHERE adate >= '$date 09:15:00' AND adate <= '$date 15:30:00'";
			$res=$this->db->query($sql);
			$strikes=$res->result_array();

            // Iterate through each minute from 9:15 to 15:30
            $time = new DateTime($date . ' 09:15:00');
            $end_time = new DateTime($date . ' 15:30:00');

            while ($time <= $end_time) {
                $current_time = $time->format('Y-m-d H:i:s');
                
                // Process each strike price
                foreach ($strikes as $strike) {
                    $symbol = $strike['angel_symbol'];
                    
                    // Get candle data for current minute
                    $sql = "SELECT open, high, low, close 
                           FROM angel_daily_options_data_5m 
                           WHERE angel_symbol = '$symbol' 
                           AND adate = '$current_time'";
					$res=$this->db->query($sql);
					$candle=$res->result_array();
		
                    if (!empty($candle)) {
                        // Calculate Bollinger Bands
                        $sql = "SELECT close 
                               FROM angel_daily_options_data_5m 
                               WHERE angel_symbol = '$symbol'
                               AND adate <= '$current_time' 
                               ORDER BY adate DESC LIMIT 20";
						$res=$this->db->query($sql);
						$prices=$res->result_array();
	

                        $sma = array_sum($prices) / count($prices);
                        $std = sqrt(array_sum(array_map(function($x) use ($sma) { 
                            return pow($x - $sma, 2); 
                        }, $prices)) / count($prices));
                        
                        $upper_band = $sma + (2 * $std);
                        $lower_band = $sma - (2 * $std);

                        // Check for dogi formation or band pierce
                        $body_size = abs($candle[0]['open'] - $candle[0]['close']);
                        $total_size = $candle[0]['high'] - $candle[0]['low'];
                        
                        if (($body_size/$total_size < 0.2) || 
                            ($candle[0]['high'] > $upper_band) || 
                            ($candle[0]['low'] < $lower_band)) {
                            
                            if (!isset($dogi_levels[$symbol])) {
                                $dogi_levels[$symbol] = array(
                                    'high' => $candle[0]['high'],
                                    'low' => $candle[0]['low']
                                );
                            }
                        }

                        // Check for trade signals
                        if (isset($dogi_levels[$symbol])) {
                            // CE trade
                            if ($candle[0]['close'] < $dogi_levels[$symbol]['low']) {
                                $trades[] = array(
                                    'date' => $current_time,
                                    'symbol' => $symbol . 'CE',
                                    'entry' => $candle[0]['close'],
                                    'sl' => $dogi_levels[$symbol]['high'],
                                    'type' => 'CE'
                                );
                            }
                            
                            // PE trade  
                            if ($candle[0]['close'] > $dogi_levels[$symbol]['high']) {
                                $trades[] = array(
                                    'date' => $current_time,
                                    'symbol' => $symbol . 'PE', 
                                    'entry' => $candle[0]['close'],
                                    'sl' => $dogi_levels[$symbol]['low'],
                                    'type' => 'PE'
                                );
                            }
                        }
                    }
                }
                
                $time->modify('+1 minute');
            }
            
            $current_date->modify('+1 day');
        }

        // Print final trade alerts
        foreach ($trades as $trade) {
            echo "Date: " . $trade['date'] . "\n";
            echo "Symbol: " . $trade['symbol'] . "\n";
            echo "Entry: " . $trade['entry'] . "\n";
            echo "Stop Loss: " . $trade['sl'] . "\n";
            echo "Type: " . $trade['type'] . "\n";
            echo "------------------------\n";
        }
        
        return $trades;
    }


    function get_pramod_stocks_list($click_db, $redis, $tf)
    {

	    	$tf_a=array('3m' => 'THREE_MINUTE', '5m' => 'FIVE_MINUTE', '15m' => 'FIFTEEN_MINUTE');

		$prev_dt=$redis->hget("HFT_IV_VALUES","PREV_DT");

		#$script=array('NIFTY','BANKNIFTY');
		$script=array();
		$script[]=array('script_name' => 'NIFTY', 'exch' => 'NSE','trim' => 12, 'script_code' => 99926000, 'script_lot' => 100, 'num_strike' => 4, 'opt_exch' => 'NFO');
		$script[]=array('script_name' => 'BANKNIFTY','exch' => 'NSE', 'trim' => 16, 'script_code' => 99926009, 'script_lot' => 100, 'num_strike' => 4,'opt_exch' => 'NFO');
		#$script[]=array('script_name' => 'SENSEX','exch' => 'BSE', 'script_code' => 99919000, 'script_lot' => 100, 'num_strike' => 4, 'opt_exch' => 'BFO');

		$dt=date("Y-m-d");
		#$dt='2025-01-24';
		$count=count($script);
		foreach($script as $key=>$val){
			$cur_index=$val['script_name'];
			print "Going for $cur_index\n";
			#$list_value="FETCH_STOCK_DATA|||".$val['exch']."|||".$val['script_code']."|||THREE_MINUTE|||$dt 09:15|||$dt 15:30|||111111";
			#print($list_value);
			#$job_values=explode("|||",$list_value);
			#$data=$this->fetch_stock_data($redis,$job_values,$acc_type);
			#if(!$data['data']){
			#	print "Exiting .. Not Data for Index For $cur_index\n";
			#	continue;
			#}
			#$close=$data['data'][count($data['data'])-1][4];
			
			$sql="select nse_symbol,close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$cur_index' order by adate desc limit 1";
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			print_r($tres);
			if(!$tres){
				continue;
			}
			$close=$tres[0]['close'];
			
			$sql="select UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st from angel_script_list where exchange='".$val['opt_exch']."' and script_name='$cur_index' and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$dt') >=0  order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 1";
			print($sql);
			$res=$this->db->query($sql);
			$result=$res->result_array();
			if(!$result){
				print "Exiting .. No Strikes for Index For $cur_index\n";
				continue;
			}
			$exp=$result[0]['st'];
			$nearestStrikes = $this->getNearestStrikes($close,$cur_index, $exp, $val['script_lot'], $val['num_strike']);
			$strks=implode("','",$nearestStrikes);
			#$strks="NIFTY26SEP2425900CE";


			#$startTime = new DateTime('09:18');
			#$endTime = new DateTime('15:30');
			#$interval = new DateInterval('PT3M');
			#$period = new DatePeriod($startTime, $interval, $endTime);
			#foreach ($period as $time) {
			#	$dte=$time->format('H:i');

			$sql="select * from angel_script_list where exchange='".$val['opt_exch']."' and script_name='$cur_index' and script_code in ('$strks')";
			print($sql."\n");
			$res=$this->db->query($sql);
			$result=$res->result_array();
			foreach($result as $k=>$v){
				print "Going for $cur_index => ".$v['script_code']."\n";
				$redis->rpush("HFTP_P1_JOB_QUEUE", $str);
				## TODO_DONE get previous day data also for checking morning alerts.

				$j=array("action" => "fetch_angel_data", "exchange" => $v["exchange"], "symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "interval" => "".$tf_a[$tf]."", "fromdate" => $prev_dt." 09:00", "todate" => $dt." 15:30", "return_params" => array("symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "action" => "process_data_jobs", "target_tablename" => "angel_daily_options_data_$tf"));
				$json=json_encode($j);
				$redis->rpush("HFTP_P1_JOB_QUEUE", $json);
			}
			sleep(5);
			$msg_new="BB hit for";
			$bb_time="";
			$bb_tf=$tf_a[$tf];
			$bb_scripts="";
			foreach($result as $k=>$v){
				#print "Going for $cur_index => ".$v['script_code']."\n";
				#$startTime = new DateTime('09:18');
				#$endTime = new DateTime('15:30');
				#$interval = new DateInterval('PT3M');
				#$period = new DatePeriod($startTime, $interval, $endTime);
				#foreach ($period as $time) {
				#	$dte=$time->format('H:i');
				$sql="SELECT * FROM angel_daily_options_data_$tf where angel_symbol='".$v['script_code']."' and date(adate)='$dt' order by adate asc";
				$res=$this->db->query($sql);
				$data=$res->result_array();

				#print($v['script_code']);
				#print_r($data);exit;
				[$hit_time, $hit_price]  = $this->checkCandleTouchLowerBollinger($data);
				if($hit_time){
					$bb_time=str_replace($dt.' ','',$hit_time);
					$bb_scripts .=substr($v['script_code'], $val['trim'])." => $hit_price\n";
				}else{
					#print "Not Found Candle => ".$v['script_code']."\n";
				}
				sleep(1);
				#}
			}
			if($bb_scripts){
				$msg_new=$msg_new." $cur_index at ".$bb_time." ".strtoupper($tf)."\n".$bb_scripts;
			}
			print($msg_new);
			if($msg_new != "BB hit for"){
				$redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "ALERTS", "msg" => $msg_new, "users" => array(194097198, 215245461, 937296665, 2136241212, 737251140, 1008481863))));
				system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/send_alert_telegram.php >> /tmp/cron_logs & ");
			}
		}
    }

	function get_index_options_data($click_db, $redis, $tf)
    {

	    $tf_a=array('3m' => 'THREE_MINUTE', '5m' => 'FIVE_MINUTE', '15m' => 'FIFTEEN_MINUTE');

		#$prev_dt=$redis->hget("HFT_IV_VALUES","PREV_DT");


		#$script=array('NIFTY','BANKNIFTY');
		$script=array();
		$script[]=array('script_name' => 'NIFTY', 'exch' => 'NSE','trim' => 12, 'script_code' => 99926000, 'script_lot' => 100, 'num_strike' => 10, 'opt_exch' => 'NFO');
		#$script[]=array('script_name' => 'BANKNIFTY','exch' => 'NSE', 'trim' => 16, 'script_code' => 99926009, 'script_lot' => 100, 'num_strike' => 5,'opt_exch' => 'NFO');
		#$script[]=array('script_name' => 'SENSEX','exch' => 'BSE', 'script_code' => 99919000, 'script_lot' => 100, 'num_strike' => 5, 'opt_exch' => 'BFO');
		$prev_dt = date('Y-m-d', strtotime('-14 days'));
		$dt=date("Y-m-d");
		#$prev_dt='2025-09-30';
		#$dt='2025-10-01';

		$count=count($script);
		foreach($script as $key=>$val){
			$cur_index=$val['script_name'];
			print "Going for $cur_index\n";
			#$list_value="FETCH_STOCK_DATA|||".$val['exch']."|||".$val['script_code']."|||THREE_MINUTE|||$dt 09:15|||$dt 15:30|||111111";
			#print($list_value);
			#$job_values=explode("|||",$list_value);
			#$data=$this->fetch_stock_data($redis,$job_values,$acc_type);
			#if(!$data['data']){
			#	print "Exiting .. Not Data for Index For $cur_index\n";
			#	continue;
			#}
			#$close=$data['data'][count($data['data'])-1][4];
			
			$sql="select nse_symbol,close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$cur_index' order by adate desc limit 1";
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			print_r($tres);
			if(!$tres){
				continue;
			}
			$close=$tres[0]['close'];
			
			$sql="select UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st from angel_script_list where exchange='".$val['opt_exch']."' and script_name='$cur_index' and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$dt') >=0  order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 3";
			print($sql);
			$res=$this->db->query($sql);
			$result=$res->result_array();
			if(!$result){
				print "Exiting .. No Strikes for Index For $cur_index\n";
				continue;
			}

			foreach($result as $k=>$v){
				print "Going for $cur_index => ".$v['script_code']."\n";
				$exp=$v['st'];
				$nearestStrikes = $this->getNearestStrikes($close,$cur_index, $exp, $val['script_lot'], $val['num_strike']);
				$strks=implode("','",$nearestStrikes);
				#$strks="NIFTY26SEP2425900CE";


				#$startTime = new DateTime('09:18');
				#$endTime = new DateTime('15:30');
				#$interval = new DateInterval('PT3M');
				#$period = new DatePeriod($startTime, $interval, $endTime);
				#foreach ($period as $time) {
				#	$dte=$time->format('H:i');

				$sql="select * from angel_script_list where exchange='".$val['opt_exch']."' and script_name='$cur_index' and script_code in ('$strks')";
				print($sql."\n");
				$res=$this->db->query($sql);
				$result=$res->result_array();
				foreach($result as $k=>$v){
					print "Going for $cur_index => ".$v['script_code']."\n";
					$redis->rpush("HFTP_P1_JOB_QUEUE", $str);
					## TODO_DONE get previous day data also for checking morning alerts.

					$j=array("action" => "fetch_angel_data", "exchange" => $v["exchange"], "symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "interval" => "".$tf_a[$tf]."", "fromdate" => $prev_dt." 09:00", "todate" => $dt." 15:30", "return_params" => array("symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "action" => "process_data_jobs", "target_tablename" => "angel_daily_options_data_$tf"));
					$json=json_encode($j);
					$redis->rpush("HFTP_P1_JOB_QUEUE", $json);
				}
			}
		}
	}

	function get_index_options_trigger_pramod($click_db, $redis, $tf){
		sleep(15);
		$tf_a=array('3m' => 'THREE_MINUTE', '5m' => 'FIVE_MINUTE', '15m' => 'FIFTEEN_MINUTE');
		$script=array();
		$script[]=array('script_name' => 'NIFTY', 'exch' => 'NSE','trim' => 12, 'script_code' => 99926000, 'script_lot' => 100, 'num_strike' => 5, 'opt_exch' => 'NFO');
		
		$sql="select distinct(angel_symbol) from angel_daily_options_data_$tf";
		$res=$this->db->query($sql);
		$result=$res->result_array();
		$final_msg="";

		foreach($result as $k=>$v){
			$tmp_msg="";
			#print "Going for $v[angel_symbol]\n";
			$sql="select * from angel_daily_options_data_$tf where angel_symbol='$v[angel_symbol]' order by adate";
			$res=$this->db->query($sql);
			$res_data=$res->result_array();
			if(!$res_data){
				continue;
			}
			$hits  = $this->check_bb_bands_hits($res_data, $v['angel_symbol']);
			if($hits){
				$tmp_msg .= "Going for $v[angel_symbol] => $tf\n";
				foreach($hits as $hit){
					#print "Hit for $v[angel_symbol] at $hit[1] $hit[2] $hit[0]\n";
					$tmp_msg .= "Got Level at $hit[1] => $hit[0]\n";
				}
			}
			if($tmp_msg){
				$final_msg .= $tmp_msg;
			}
		}
		print $final_msg;
		#exit;
		if($final_msg){
			$redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "ALERTS", "msg" => "Pramod BB Strategy \n".$final_msg, "users" => array(194097198, 215245461, 937296665, 2136241212, 737251140, 1008481863))));
			system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/send_alert_telegram.php >> /tmp/cron_logs & ");
		}
	}

	function get_index_options_trigger_kt($click_db, $redis, $tf){
		sleep(15);
		$tf_a=array('3m' => 'THREE_MINUTE', '5m' => 'FIVE_MINUTE', '15m' => 'FIFTEEN_MINUTE');
		$script=array();
		$script[]=array('script_name' => 'NIFTY', 'exch' => 'NSE','trim' => 12, 'script_code' => 99926000, 'script_lot' => 100, 'num_strike' => 5, 'opt_exch' => 'NFO');

		$timeframeMap = [
			'3m' => 3,
			'5m' => 5,
			'15m' => 15,
			'1hr' => 60
		];
		$tfKey = $tf ?? '15m';
		$tfMin = $timeframeMap[$tfKey] ?? 15;

		$final_msg="";
		foreach($script as $k=>$v){
			$cur_index=$v['script_name'];
			print "Going for $cur_index\n";
			// Fetch recent 1-minute data for the index (e.g., NIFTY)
			$sql = "SELECT adate, open, high, low, close, total_traded_qty FROM hft_db_data.angel_nse_indexes_1min WHERE nse_symbol = '$cur_index' AND toString(adate) NOT like('% 09:07:00') ORDER BY adate DESC LIMIT " . ($tfMin * 30); // get enough to cover several bars
			$click_state = $click_db->select($sql);
			$data = $click_state->rows();
			if (!$data || count($data) < $tfMin + 2) {
				continue;
			}
			// Convert to correct time frame (OHLC aggregation)
			$data = array_reverse($data);
			#print_r($data);

			$tfData = [];
			for ($i = 0; $i < count($data); $i += $tfMin) {
				$chunk = array_slice($data, $i, $tfMin);
				if (count($chunk) < $tfMin) {
					break;
				}
				$ohlc = [
					'adate' => $chunk[$tfMin-1]['adate'],
					'open' => $chunk[0]['open'],
					'high' => max(array_column($chunk, 'high')),
					'low' => min(array_column($chunk, 'low')),
					'close' => $chunk[$tfMin-1]['close'],
					'total_traded_qty' => array_sum(array_column($chunk, 'total_traded_qty')),
				];
				$tfData[] = $ohlc;
			}
			#print_r($tfData);
			$cnt = count($tfData);
			if ($cnt < 2) {
				continue;
			}
			// Define basic hammer and hanging man detection (can be improved)
			// Check last two candles
			$last = $tfData[$cnt-1];
			$prev = $tfData[$cnt-2];
			if ($this->is_hammer_or_hangman($prev) && $this->is_hammer_or_hangman($last)) {
				$final_msg .= "[$tfKey] $cur_index: 2 consecutive Hammer/Hangman candles detected at {$last['adate']}\n";
			}
		}
		
		print $final_msg;
		#exit;
		if($final_msg){
			$redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "ALERTS", "msg" => "KT Strategy \n".$final_msg, "users" => array(194097198))));
			system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/send_alert_telegram.php >> /tmp/cron_logs & ");
		}
	}

	function is_hammer_or_hangman($candle){
		$body = abs($candle['open'] - $candle['close']);
		$range = $candle['high'] - $candle['low'];
		if ($range == 0) return false;
		$lower_wick = min($candle['open'], $candle['close']) - $candle['low'];
		$upper_wick = $candle['high'] - max($candle['open'], $candle['close']);
		return $lower_wick > 1.5 * $body && $upper_wick <= $body && $body < 0.4 * $range;
	}

	function get_index_options_trigger_shrikant($click_db, $redis, $tf){
		sleep(15);
		$tf_a=array('3m' => 'THREE_MINUTE', '5m' => 'FIVE_MINUTE', '15m' => 'FIFTEEN_MINUTE');
		$script=array();
		$script[]=array('script_name' => 'NIFTY', 'exch' => 'NSE','trim' => 12, 'script_code' => 99926000, 'script_lot' => 100, 'num_strike' => 5, 'opt_exch' => 'NFO');
		$script[]=array('script_name' => 'BANKNIFTY', 'exch' => 'NSE','trim' => 16, 'script_code' => 99926009, 'script_lot' => 100, 'num_strike' => 5, 'opt_exch' => 'NFO');
		$script[]=array('script_name' => 'SENSEX', 'exch' => 'BSE','trim' => 16, 'script_code' => 99919000, 'script_lot' => 100, 'num_strike' => 5, 'opt_exch' => 'BFO');
		
		$sql="select distinct(angel_symbol) from angel_daily_options_data_$tf";
		$res=$this->db->query($sql);
		$result=$res->result_array();
		$final_msg="";

		foreach($result as $k=>$v){
			$tmp_msg="";
			#print "Going for $v[angel_symbol]\n";
			$sql="select * from angel_daily_options_data_$tf where angel_symbol='$v[angel_symbol]' order by adate";
			$res=$this->db->query($sql);
			$res_data=$res->result_array();
			if(!$res_data){
				continue;
			}
			$hits  = $this->check_shrikant_volume_strategy_new($res_data, $v['angel_symbol']);
			if($hits){
				$tmp_msg .= "Going for $v[angel_symbol] => $tf\n";
				foreach($hits as $hit){
					#print "Hit for $v[angel_symbol] at $hit[1] $hit[2] $hit[0]\n";
					$tmp_msg .= "Got Level at $hit[1] => $hit[0]\n";
				}
			}
			if($tmp_msg){
				$final_msg .= $tmp_msg;
			}
		}
		print $final_msg;
		#exit;
		if($final_msg){
			$final_msg_hash = md5($final_msg);
			$key_name="HFT_SHRIKANT_VOLUME_STRATEGY_".$tf."_".$final_msg_hash;
			$tmpres = $redis->setnx($key_name, $final_msg);
			$redis->expire($key_name, 60*60);
			if($tmpres){
				print "Sending Alert for $key_name\n";
				$redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "ALERTS", "msg" => "Shrikant Volume Strategy \n".$final_msg, "users" => array(194097198, 215245461, 937296665, 2136241212, 737251140, 1008481863))));
				system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/send_alert_telegram.php >> /tmp/cron_logs & ");
			}else{
				print "Alert already sent for $key_name\n";
			}
		}
	}


	function get_shrikant_volumme_strategy_daily($click_db, $redis, $tf)
    {

	    	$tf_a=array('3m' => 'THREE_MINUTE', '5m' => 'FIVE_MINUTE', '15m' => 'FIFTEEN_MINUTE');

		$prev_dt=$redis->hget("HFT_IV_VALUES","PREV_DT");

		#$script=array('NIFTY','BANKNIFTY');
		$script=array();
		$script[]=array('script_name' => 'NIFTY', 'exch' => 'NSE','trim' => 12, 'script_code' => 99926000, 'script_lot' => 100, 'num_strike' => 5, 'opt_exch' => 'NFO');
		#$script[]=array('script_name' => 'BANKNIFTY','exch' => 'NSE', 'trim' => 16, 'script_code' => 99926009, 'script_lot' => 100, 'num_strike' => 5,'opt_exch' => 'NFO');
		#$script[]=array('script_name' => 'SENSEX','exch' => 'BSE', 'script_code' => 99919000, 'script_lot' => 100, 'num_strike' => 5, 'opt_exch' => 'BFO');

		$dt=date("Y-m-d");
		#$prev_dt='2025-09-30';
		#$dt='2025-10-01';

		$count=count($script);
		foreach($script as $key=>$val){
			$cur_index=$val['script_name'];
			print "Going for $cur_index\n";
			#$list_value="FETCH_STOCK_DATA|||".$val['exch']."|||".$val['script_code']."|||THREE_MINUTE|||$dt 09:15|||$dt 15:30|||111111";
			#print($list_value);
			#$job_values=explode("|||",$list_value);
			#$data=$this->fetch_stock_data($redis,$job_values,$acc_type);
			#if(!$data['data']){
			#	print "Exiting .. Not Data for Index For $cur_index\n";
			#	continue;
			#}
			#$close=$data['data'][count($data['data'])-1][4];
			
			$sql="select nse_symbol,close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$cur_index' order by adate desc limit 1";
			$click_state=$click_db->select($sql); 
			$tres=$click_state->rows();
			print_r($tres);
			if(!$tres){
				continue;
			}
			$close=$tres[0]['close'];
			
			$sql="select UPPER(DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'), '%d%b%y')) AS st from angel_script_list where exchange='".$val['opt_exch']."' and script_name='$cur_index' and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$dt') >=0  order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 1";
			print($sql);
			$res=$this->db->query($sql);
			$result=$res->result_array();
			if(!$result){
				print "Exiting .. No Strikes for Index For $cur_index\n";
				continue;
			}
			$exp=$result[0]['st'];
			$nearestStrikes = $this->getNearestStrikes($close,$cur_index, $exp, $val['script_lot'], $val['num_strike']);
			$strks=implode("','",$nearestStrikes);
			#$strks="NIFTY26SEP2425900CE";


			#$startTime = new DateTime('09:18');
			#$endTime = new DateTime('15:30');
			#$interval = new DateInterval('PT3M');
			#$period = new DatePeriod($startTime, $interval, $endTime);
			#foreach ($period as $time) {
			#	$dte=$time->format('H:i');

			$sql="select * from angel_script_list where exchange='".$val['opt_exch']."' and script_name='$cur_index' and script_code in ('$strks')";
			print($sql."\n");
			$res=$this->db->query($sql);
			$result=$res->result_array();
			foreach($result as $k=>$v){
				print "Going for $cur_index => ".$v['script_code']."\n";
				$redis->rpush("HFTP_P1_JOB_QUEUE", $str);
				## TODO_DONE get previous day data also for checking morning alerts.

				$j=array("action" => "fetch_angel_data", "exchange" => $v["exchange"], "symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "interval" => "".$tf_a[$tf]."", "fromdate" => $prev_dt." 09:00", "todate" => $dt." 15:30", "return_params" => array("symboltoken" => $v["script_token"], "scr_code" => $v["script_code"], "action" => "process_data_jobs", "target_tablename" => "angel_daily_options_data_$tf"));
				$json=json_encode($j);
				$redis->rpush("HFTP_P1_JOB_QUEUE", $json);
			}
			sleep(5);
			$msg_new="Volume Strategy hit for";
			$bb_time="";
			$bb_tf=$tf_a[$tf];
			$bb_scripts="";
			foreach($result as $k=>$v){
				#print "Going for $cur_index => ".$v['script_code']."\n";
				#$startTime = new DateTime('09:18');
				#$endTime = new DateTime('15:30');
				#$interval = new DateInterval('PT3M');
				#$period = new DatePeriod($startTime, $interval, $endTime);
				#foreach ($period as $time) {
				#	$dte=$time->format('H:i');
				$sql="SELECT * FROM angel_daily_options_data_$tf where angel_symbol='".$v['script_code']."' and date(adate)='$dt' order by adate asc";
				$res=$this->db->query($sql);
				$data=$res->result_array();

				#print($v['script_code']);
				#print_r($data);exit;
				[$hit_time, $hit_price]  = $this->check_shrikant_volume_strategy($data, $v['script_code']);
				if($hit_time){
					$bb_time=str_replace($dt.' ','',$hit_time);
					$bb_scripts .=substr($v['script_code'], $val['trim'])." => $hit_price\n";
				}else{
					#print "Not Found Candle => ".$v['script_code']."\n";
				}
				sleep(1);
				#}
			}
			if($bb_scripts){
				$msg_new=$msg_new." $cur_index at ".$bb_time." ".strtoupper($tf)."\n".$bb_scripts;
			}
			print($msg_new);
			if($msg_new != "BB hit for"){
				$redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "ALERTS", "msg" => $msg_new, "users" => array(194097198, 215245461, 937296665, 2136241212, 737251140, 1008481863))));
				system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/send_alert_telegram.php >> /tmp/cron_logs & ");
			}
		}
    }

    function calculateSMA($values, $period) {
		$sum = array_sum(array_slice($values, -$period));
		return $sum / $period;
	}

	function calculateStandardDeviation($values, $period) {
		$sma = $this->calculateSMA($values, $period);
		$variance = 0;

		foreach (array_slice($values, -$period) as $value) {
			$variance += pow($value - $sma, 2);
		}

		return sqrt($variance / $period);
	}


	function check_shrikant_volume_strategy($candles, $cur_index, $period = 20, $margin = 0.01) {
		#print_r($candles);exit;
	// Implements Shrikant Volume Pattern Strategy for angel_daily_options_data_15m schema
	// $candles: array of associative arrays, each candle: ['adate', 'open', 'high', 'low', 'close', 'total_traded_qty', ...]
	// Returns: [entry_time, entry_price] if pattern found, else [null, null]

	// Need at least 6 candles to check the last 5 bars and the bar before the red candle
	if (count($candles) < 6) {
		return [null, null];
	}

	// Iterate from the end, check last 5 bars window
	#for ($i = 4; $i <= count($candles); $i++) {
		//print "Roung => $i for $cur_index\n";
	// Indices for the 5 bars
		$i=count($candles);
		$bar0 = $candles[$i-4];     // first of the 5 (oldest in window)
		$bar1 = $candles[$i-3];
		$bar2 = $candles[$i-2];
		$bar3 = $candles[$i-1];
		$bar4 = $candles[$i];   // most recent

		// 1. First bar (bar0) must be red and its volume > previous bar's volume
		$prev_bar = $candles[$i-5];
		$isRed = $bar1['close'] < $bar1['open']; // red candle
		$volHigher = $bar1['total_traded_qty'] > $bar0['total_traded_qty'];

		// 2. Next three bars (bar1, bar2, bar3) must be green
		$isGreen1 = $bar2['close'] > $bar2['open'];
		$isGreen2 = $bar3['close'] > $bar3['open'];
		$isGreen3 = $bar4['close'] > $bar4['open'];
		#$isGreenVol1 = $bar2['total_traded_qty'] > $bar1['total_traded_qty'];
		$isGreenVol2 = $bar3['total_traded_qty'] > $bar2['total_traded_qty'];
		$isGreenVol3 = $bar4['total_traded_qty'] > $bar3['total_traded_qty'];
		if ($isRed && $volHigher && $isGreen1 && $isGreen2 && $isGreen3 && $isGreenVol2 && $isGreenVol3) {
			$entry_time = $bar4['adate'];
			$entry_price = $bar1['high']; // open price of entry candle
			// SL is low of candle before the red candle ($prev_bar['low'])
			// You can return SL as well if needed
			return [$entry_time, $entry_price];
		}
	#}
		return [null, null];
	}

	function check_shrikant_volume_strategy_new($candles, $cur_index, $period = 20, $margin = 0.01) {
		#print_r($candles);exit;
	// Implements Shrikant Volume Pattern Strategy for angel_daily_options_data_15m schema
	// $candles: array of associative arrays, each candle: ['adate', 'open', 'high', 'low', 'close', 'total_traded_qty', ...]
	// Returns: [entry_time, entry_price] if pattern found, else [null, null]
		$hits=array();
	// Need at least 6 candles to check the last 5 bars and the bar before the red candle
		if (count($candles) < 6) {
			return $hits;
		}

	// Iterate from the end, check last 5 bars window
		for ($i = 5; $i <= count($candles); $i++) {
			//print "Roung => $i for $cur_index\n";
		// Indices for the 5 bars
			#$i=count($candles);
			$bar0 = $candles[$i-4];     // first of the 5 (oldest in window)
			$bar1 = $candles[$i-3];
			$bar2 = $candles[$i-2];
			$bar3 = $candles[$i-1];
			$bar4 = $candles[$i];   // most recent
			$current_price = $candles[count($candles)-1]['close'];
			// 1. First bar (bar0) must be red and its volume > previous bar's volume
			$prev_bar = $candles[$i-5];
			$isRed = $bar1['close'] < $bar1['open']; // red candle
			$volHigher = $bar1['total_traded_qty'] > $bar0['total_traded_qty'];

			// 2. Next three bars (bar1, bar2, bar3) must be green
			$isGreen1 = $bar2['close'] > $bar2['open'];
			$isGreen2 = $bar3['close'] > $bar3['open'];
			$isGreen3 = $bar4['close'] > $bar4['open'];
			#$isGreenVol1 = $bar2['total_traded_qty'] > $bar1['total_traded_qty'];
			$isGreenVol2 = $bar3['total_traded_qty'] > $bar2['total_traded_qty'];
			$isGreenVol3 = $bar4['total_traded_qty'] > $bar3['total_traded_qty'];
			if ($isRed && $volHigher && $isGreen1 && $isGreen2 && $isGreen3 && $isGreenVol2 && $isGreenVol3) {
				$entry_time = $bar4['adate'];
				$entry_price = $bar1['high']; // open price of entry candle
				// SL is low of candle before the red candle ($prev_bar['low'])
				// You can return SL as well if needed

				$percentDiff = abs($entry_price - $current_price) / $current_price;
				if ($percentDiff <= $margin) {
					$hits[] = [$entry_time, $entry_price];
				}
			}
		}
		return $hits;
	}


	function check_bb_bands_hits($candles, $cur_index, $period = 20, $margin = 0.01) {
		#print_r($candles);exit;
	// Implements Shrikant Volume Pattern Strategy for angel_daily_options_data_15m schema
	// $candles: array of associative arrays, each candle: ['adate', 'open', 'high', 'low', 'close', 'total_traded_qty', ...]
	// Returns: [entry_time, entry_price] if pattern found, else [null, null]
		$hits=array();
	// Need at least 6 candles to check the last 5 bars and the bar before the red candle
		if (count($candles) < 20) {
			return $hits;
		}

		$current_price = $candles[count($candles)-1]['close'];
	// Iterate from the end, check last 5 bars window
		for ($i = $period; $i <= count($candles); $i++) {
		// Get the last 20 candles ending at $i-1 (so window: [$i-20, $i-1])
			$windowCandles = array_slice($candles, $i-$period, $period);
			$closePrices = array_column($windowCandles, 'close');

			$sma = $this->calculateSMA($closePrices, $period);
			$stdDev = $this->calculateStandardDeviation($closePrices, $period);

			$upperBand = $sma + (2 * $stdDev);
			$lowerBand = $sma - (2 * $stdDev);
			$entry_time = $windowCandles[count($windowCandles)-1]['adate'];

			$close_price = $windowCandles[count($windowCandles)-1]['close'];
			$percentDiff = abs($close_price - $current_price) / $current_price;

			print "Percent Diff : ".$percentDiff."  Close Price : ".$close_price."  Current Price : ".$current_price."  Lower Band : ".$lowerBand."  Upper Band : ".$upperBand."\n";

			if($close_price <= $lowerBand && $current_price >= $lowerBand) {
				if ($percentDiff <= $margin) {
					$hits[] = [$entry_time, $close_price];
				}
			}
			
		}
		return $hits;
	}

	function checkCandleTouchLowerBollinger_all($candles, $period = 20, $margin = 0.01) {
		$closePrices = array_column($candles, 4); // Get all close prices for SMA and Std Dev
		#print_r($closePrices);exit;
		// Iterate over candles
		foreach ($candles as $candle) {
			$open = $candle[1];
			$high = $candle[2];
			$low = $candle[3];
			$close = $candle[4];
			// Calculate Bollinger Bands for this candle
			$sma = $this->calculateSMA($closePrices, $period);
			$stdDev = $this->calculateStandardDeviation($closePrices, $period);
			$lowerBollingerBand = $sma - (2 * $stdDev);
			// Check if the low of the candle touched the lower Bollinger Band
			print "Lower BB - $lowerBollingerBand\n";
			if ($low <= $lowerBollingerBand) {
				// Check if the open and close are within 1% margin
				$percentageDifference = abs($open - $close) / $open;
				#print_r($candle);
				print("Pct Diff : ".$percentageDifference."  Lower BB : ".$lowerBollingerBand."\n");
				if ($percentageDifference <= $margin) {
					print($candle[0]."\n"); // Candle meets the criteria
				}
			}
		}
		return false; // No candle met the criteria
	}

	function checkCandleTouchLowerBollinger($candles, $period = 20, $margin = 0.01) {
		$closePrices = array_column($candles, 'close'); // Get all close prices for SMA and Std Dev
		#print_r($closePrices);exit;
		// Iterate over candles
		#foreach ($candles as $candle) {
			$cnt=count($candles)-1;
			$open = $candles[$cnt]['open'];
			$high = $candles[$cnt]['high'];
			$low = $candles[$cnt]['low'];
			$close = $candles[$cnt]['close'];

			// Calculate Bollinger Bands for this candle
			$sma = $this->calculateSMA($closePrices, $period);
			$stdDev = $this->calculateStandardDeviation($closePrices, $period);
			$lowerBollingerBand = $sma - (2 * $stdDev);
			// Check if the low of the candle touched the lower Bollinger Band
			if ( $open <= $lowerBollingerBand && $close <= $lowerBollingerBand) {
				#if($open==0){
				#	$open=1;
				#}
				## Delta 0.7 to 0.85
				### TODO Check this condition 
				// Check if the open and close are within 1% margin
				#$percentageDifference = abs($open - $close) / $open;
			#print_r($candle);
			#print($percentageDifference);
				#if ($percentageDifference <= $margin) {
					return [$candles[$cnt]['adate'], $close]; // Candle meets the criteria
				#}
			}
		#}

		return [false, false]; // No candle met the criteria
	}

    function getNearestStrikes_S($niftyClose,$sym, $exp, $interval = 50, $cnt, $exch) {
		// Round down to the nearest strike interval
	    #$exp="24OCT";
	    	print ("$niftyClose,$sym, $exp, $interval, $cnt, $exch");
		$baseStrike = (floor($niftyClose / $interval) * $interval);
		print("Base Strike : ".$baseStrike);
		$strikes=array();
		for($i=0;$i<$cnt;$i++){
			$value=$baseStrike-($i*$interval);
			$strikes[]=$sym.$exp.$value."PE";
		}

		for($i=0;$i<$cnt;$i++){
			print($sym.$exp.$value."CE\n");
			$value=$baseStrike+($i*$interval);
			$strikes[]=$sym.$exp.$value."CE";
		}
		
		return $strikes;
    }

    function getNearestStrikes_Straddle($niftyClose,$sym, $exp, $interval = 50, $cnt, $exch) {
                // Round down to the nearest strike interval
            #$exp="24OCT";
                print ("$niftyClose,$sym, $exp, $interval, $cnt, $exch");
                $baseStrike = (round($niftyClose / $interval) * $interval)-50*($cnt/2) ;
                print("Base Strike : ".$baseStrike);
                $strikes=array();
                for($i=0;$i<$cnt;$i++){
                        $value=$baseStrike+($i*$interval);
                        $strikes[]=$sym.$exp.$value."PE";
                        $strikes[]=$sym.$exp.$value."CE";
                }
                return $strikes;
    }



    function getNearestStrikes($niftyClose,$sym, $exp, $interval = 50, $cnt) {
		// Round down to the nearest strike interval
		$baseStrike = (floor($niftyClose / $interval) * $interval) + ((ceil($cnt/2)*2)*$interval)/2;
		print "\nBaseStrike : $baseStrike\n";
		$strikes=array();
		for($i=0;$i<$cnt;$i++){
			$value=$baseStrike-($i*$interval);
			$strikes[]=$sym.$exp.$value."CE";
			$strikes[]=$sym.$exp.$value."PE";
		}
		#print_r($strikes);exit;
		return $strikes;
    }

	function getATMPrice($niftyClose, $interval = 50)
	{
		return round($niftyClose / $interval) * $interval;
	}

	function getNearestStrikesBare($niftyClose,$sym, $exp, $interval = 50, $cnt) {
                // Round down to the nearest strike interval
		print($niftyClose);
                $baseStrike = floor($niftyClose / $interval) * $interval;
                $strikes=array();
                for($i=0;$i<$cnt;$i++){
                $value=$baseStrike+($i*$interval);
                        $strikes[]=$value;
                }

                for($i=0;$i<$cnt;$i++){
                        $value=$baseStrike-($i*$interval);
                        $strikes[]=$value;
                }
		print_r($strikes);
                return $strikes;
    }

    function fetch_stock_data($redis, $input, $acc_type="V57158")
    {
		#print "\nGoing for Acc : ".$acc_type." : Token : ".$input[6]."\n";
		$acc_name=$acc_type;
		$data=array();
		$data['exchange']=$input[1];
		$data['symboltoken']=$input[2];
		$data['interval']=$input[3];
		$data['fromdate']=$input[4];
		$data['todate']=$input[5];
		$code=$input[6];
		#print($acc_name."_jwtToken");
		$jwtToken=$redis->get($acc_name."_jwtToken");
		#print($jwtToken."\n");#exit;
		if(!$jwtToken){
			$pass=$redis->hget("HFT_ACC_DETAILS",$acc_name."_MPIN");
			$result= $this->get_curl_output($this->config->config['urls']['angel_login_url'],array('clientcode' => $acc_name,'password' => $pass,'totp' => $code),'',$redis);
			$jwtToken=$result['data']['jwtToken'];
			$refreshToken=$result['data']['refreshToken'];
			$feedToken=$result['data']['feedToken'];
			$redis->set($acc_name."_jwtToken",$jwtToken);
			$redis->set($acc_name."_refreshToken",$refreshToken);
			$redis->set($acc_name."_feedToken",$feedToken);
		}

		$candle_data=$this->get_curl_output($this->config->config['urls']['get_candle_data'],$data, $jwtToken,$redis);
        return $candle_data;        
    }

    function get_angel_url_output($redis,$url, $acc_id, $data, $curl_type)
    {
        print "Going for Acc : ".$acc_id." : url : ".$url."\n";
        $jwtToken=$redis->get($acc_id."_jwtToken");
        $candle_data=$this->get_curl_output($url,$data, $jwtToken,$redis, $curl_type);
		print_r($candle_data);
    }

    function get_available_cash_all_acc($redis)
    {
	    $url=$this->config->config['urls']['angel_base_url']."user/v1/getRMS";
	    $sql="SELECT * FROM hft_trading_account_master where account_active=1";
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    foreach($result as $k=>$v){
		    $acc_id=$v['name'];
		    $jwtToken=$redis->get($acc_id."_jwtToken");
		    $res=$this->get_curl_output($url,array(), $jwtToken,$redis, "GET");
		    print "Going for Acc : ".$acc_id." acc_name : ".$v['account_name']." : cash : ".$res['data']['availablecash']."\n";
		    $sql="INSERT INTO hft_trading_accounts_cash_balance values(NULL,".$v['id'].",'".$v['name']."','".$res['data']['availablecash']."',NOW());";
		    $res=$this->db->query($sql);
	    }
    }



	function identify_pattern_in_data(string $stocks_type, $redis)
	{
		#$adate=date("Y-m-d");
		#$adate="2024-09-29";
		$period = 20;
		ini_set('memory_limit', '1G');

		$sub_sql="select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST') order by script_name";

		if($stocks_type == "NIFTY50"){
			$sql="select distinct(angel_symbol) as script from angel_daily_equity_data_mem where angel_symbol in (select script_name from angel_script_list where exchange='NSE' and script_code like '%-EQ' and script_name in ($sub_sql) $adate";
		}else{
			$sql="select distinct(angel_symbol) as script from angel_daily_equity_data_mem  where angel_symbol not in (select script_name from angel_script_list where exchange='NSE' and script_code like '%-EQ' and script_name in ($sub_sql) $adate";
		}

		#print($sql);exit;

		$query = $this->db->query($sql);
		$stocks = $query->result_array();
		$alert_stocks="";
		foreach($stocks as $v){
			$scr=$v['script'];
			#$scr='CHAMBLFERT';
			print "Going for stock : $scr\n";
			$sql = "SELECT adate, open, high, low, close, total_traded_qty FROM angel_daily_equity_data_mem WHERE angel_symbol='$scr' ORDER BY adate DESC limit 375";
			$query = $this->db->query($sql);
			$one_min_data = $query->result_array();	
			#print($sql."\n");
			$transformed_data_15=$this->convert_data_timeframe(array_reverse($one_min_data),15);

			$ema = $this->calculate_ema($transformed_data_15, $period, 'close');
			$sma = $this->calculate_sma($transformed_data_15, $period, 'close');

			// Check for two consecutive inverted hammers touching the EMA or SMA
			$consecutive_inverted_hammers = 0;
			$pattern_found = false;
			$cnt=count($ema);

			$current_candle = $transformed_data_15[$cnt-1];
			$previous_candle = $transformed_data_15[$cnt-2];
			$current_ema = $ema[$cnt-1];
			$current_sma = $sma[$cnt-2];
			$pattern_found = 0;
			#print_r($previous_candle);
			print "$current_ema, $current_sma\n";
			if(!$this->is_inverted_hammer($current_candle) && !$this->is_inverted_hammer($previous_candle)){
				continue;
			}

			if ($this->is_touching_ma($current_candle, $current_ema) || $this->is_touching_ma($current_candle, $current_sma)) {
				$pattern_found++;
			}

			if ($this->is_touching_ma($previous_candle, $current_ema) || $this->is_touching_ma($previous_candle, $current_sma)) {
				$pattern_found++;
			}
			if ($pattern_found == 2) {
				echo "Two Pin : $scr\n";
				$alert_stocks .= $scr."\n";
			}
		}
		if($alert_stocks){
			$redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "ALERTS", "msg" => "Pin Alert\n".$alert_stocks, "users" => array(194097198))));
			system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/send_alert_telegram.php >> /tmp/cron_logs & ");
		}
	}

	private function calculate_ema(array $data, int $period, string $price_key)
	{
		$ema = [];
		$multiplier = 2 / ($period + 1);

		// Calculate SMA for the first EMA value
		$sma = array_sum(array_slice(array_column($data, $price_key), 0, $period)) / $period;
		$ema[] = $sma;

		for ($i = 1; $i < count($data); $i++) {
			$ema[] = ($data[$i][$price_key] - $ema[$i - 1]) * $multiplier + $ema[$i - 1];
		}

		return $ema;
	}

	private function calculate_sma(array $data, int $period, string $price_key)
	{
		$sma = [];
		$sum = 0;

		for ($i = 0; $i < count($data); $i++) {
			$sum += $data[$i][$price_key];
			if ($i >= $period) {
				$sum -= $data[$i - $period][$price_key];
			}
			$sma[] = ($i < $period - 1) ? null : $sum / $period;
		}

		return $sma;
	}

	private function is_inverted_hammer(array $candle)
	{
		$body_size = abs($candle['close'] - $candle['open']);
		$upper_wick = $candle['high'] - max($candle['open'], $candle['close']);
		$lower_wick = min($candle['open'], $candle['close']) - $candle['low'];
		if($body_size == 0){
			$body_size=1;
		}
		// Inverted hammer criteria
		$is_bearish = $candle['close'] < $candle['open'];
		$upper_wick_size = $upper_wick / $body_size;
		$lower_wick_size = $lower_wick / $body_size;

		return $is_bearish && $upper_wick_size > 2 && $lower_wick_size < 0.1;
	}

	private function is_touching_ma(array $candle, float $ma_value)
	{
		$tolerance = 0.001; // 0.1% tolerance
		$high_touch = abs($candle['high'] - $ma_value) / $ma_value <= $tolerance;
		$low_touch = abs($candle['low'] - $ma_value) / $ma_value <= $tolerance;
		return $high_touch || $low_touch;
	}

    function convert_data_timeframe($data, $period)
    {
        // Fetch 1-minute data from the database
        $trans_data = array();
        $temp_candle = array();
        $candle_count = 0;

        foreach ($data as $row) {
            $minute = intval(date('i', strtotime($row['adate'])));
            if ($candle_count == 0) {
                $temp_candle = array(
                    'adate' => $row['adate'],
                    'open' => $row['open'],
                    'high' => $row['high'],
                    'low' => $row['low'],
                    'close' => $row['close'],
                    'total_traded_qty' => $row['total_traded_qty']
                );
            } else {
                $temp_candle['high'] = max($temp_candle['high'], $row['high']);
                $temp_candle['low'] = min($temp_candle['low'], $row['low']);
                $temp_candle['close'] = $row['close'];
                $temp_candle['total_traded_qty'] += $row['total_traded_qty'];
            }

            $candle_count++;

            if ($candle_count == $period || $minute % $period == $period-1) {
                $trans_data[] = $temp_candle;
                $candle_count = 0;
            }
        }

        return $trans_data;
    }

    function get_current_open_positions($redis)
    {
	    $url=$this->config->config['urls']['angel_base_url']."order/v1/getPosition";
	    $sql="SELECT * FROM hft_trading_account_master where account_active=1";
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    $data=array();
	    foreach($result as $k=>$v){
		    $acc_id=$v['name'];
		    $jwtToken=$redis->get($acc_id."_jwtToken");
		    $res=$this->get_curl_output($url,array(), $jwtToken,$redis, "GET");
		    if($res['data']){
		        foreach($res['data'] as $k1=>$v1){
					#print_r($v1);
					print "Today Status : acc_name : ".$v['account_name']." : script : ".$v1['tradingsymbol']." : Qty ".$v1['netqty']." Pnl Value : ".$v1['pnl']."\n";
					$data[] = array('acc_name' => $v['account_name'], 'script' => $v1['tradingsymbol'], 'netqty' => $v1['netqty'], 'netvalue' => $v1['pnl']);
				}
		    }
	    }
	    if($data){
		    $this->push_to_gsheet($data,"1hOVkIDEn4hBEywQx9-GXV3urxY8bq9Lb9PojTWwLtjY","TodayTrades!A2");
	    }
    }

    function place_order_call($redis, $input, $list_value)
    {
	$acc_type=$input[0];
        print "Going for Acc : ".$acc_type." : Token : ".$input[13]."\n";
        $acc_name=$acc_type;
	$data=array();
        $data['variety']=$input[1];
        $data['tradingsymbol']=$input[2];
        $data['symboltoken']=$input[3];
        $data['transactiontype']=$input[4];
        $data['exchange']=$input[5];
        $data['ordertype']=$input[6];
        $data['producttype']=$input[7];
        $data['duration']=$input[8];
        $data['price']=$input[9];
        $data['squareoff']=$input[10];
        $data['stoploss']=$input[11];
        $data['quantity']=$input[12];
        $code=$input[13];
        $data['automation_id']=$input[14];
        $data['master_acc_id']=$input[15];
	$data['master_order_id']=$input[16];
	$data['cancelsize']=$input[17];
	$data['status']=$input[18];
	$order_type=$input[19];

	$key_name="HFT_ORDERS_DONE_".$data['automation_id']."_".$data['master_acc_id']."_".$data['master_order_id']."_".$acc_type;
	$exist_order=$redis->get($key_name);
	if($exist_order){
		$data['orderid']=$exist_order;
	}

	if($order_type != "AB02"){
		if($exist_order){
			$order_type = "modify_order";
		}else{
			$order_type = "buy_order";
		}

	}

        #print($acc_name."_jwtToken");
        $jwtToken=$redis->get($acc_name."_jwtToken");
        #print($jwtToken);exit;
	if(!$jwtToken){
	    $pass=$redis->hget("HFT_ACC_DETAILS",$acc_name."_MPIN");
            $result= $this->get_curl_output($this->config->config['urls']['angel_login_url'],array('clientcode' => $acc_name,'password' => $pass,'totp' => $code),'',$redis);
            $jwtToken=$result['data']['jwtToken'];
            $refreshToken=$result['data']['refreshToken'];
            $feedToken=$result['data']['feedToken'];
            $redis->set($acc_name."_jwtToken",$jwtToken);
            $redis->set($acc_name."_refreshToken",$refreshToken);
            $redis->set($acc_name."_feedToken",$feedToken);
        }

        $candle_data=$this->get_curl_output($this->config->config['urls'][$order_type],$data, $jwtToken,$redis);
	file_put_contents("/tmp/order_updates.log",print_r($candle_data,true));
	if(isset($candle_data['data']['uniqueorderid'])){
		print "Order Details\n";
		sleep(5);
		$det=$this->get_curl_output($this->config->config['urls']['angel_base_url']."order/v1/details/".$candle_data['data']['uniqueorderid'],array(),$jwtToken,$redis, "GET");
		$sql="INSERT into hft_automation_trade_log values(NULL,".$data['automation_id'].",'".$data['master_acc_id']."','".$data['mast_order_id']."','$acc_type','".$candle_data['data']['uniqueorderid']."',".$det['data']['orderid'].",'".$list_value."','".json_encode($data)."',NOW())";
		$res=$this->db->query($sql);
		if(!$exist_order){
			$redis->set($key_name,$det['data']['orderid']);
		}

		#print "sleeping for 5 secs and cancelling ORDER : ".$det['data']['orderid']."\n";
		#sleep(10);
		#$det=$this->get_curl_output($this->config->config['urls']['angel_base_url']."order/v1/cancelOrder",array("variety" => "NORMAL","orderid" => $det['data']['orderid']),$jwtToken,$redis);
	}
        return $candle_data;
    }

    function process_order_automation($redis, $jobs_signal)
    {
	    $jobdata=json_decode($jobs_signal,true);
	    $sql="INSERT INTO hft_automation_signals_log values(NULL,'".$jobs_signal."',NOW())";
            $res=$this->db->query($sql);
	    $acc_id=$jobdata['user-id'];
	    $key_data=$redis->keys("HFT_AUTOMATION_*_".$acc_id);
	    if($key_data){
		    foreach($key_data as $v){
			    if($jobdata['order-status'] == "AB01" || $jobdata['order-status'] == "AB02"){
				    $jobs=json_decode($redis->get($v),true);
				    foreach($jobs as $v1){
					    $res1=explode("_",$v);
					    $automation_id=$res1[2];
					    $mast_order=$jobdata["orderData"]["orderid"];
					    $qty=$jobdata['orderData']['quantity']*$v1['order_multiplier'];
					    #$list_value="V53664|||NORMAL|||NIFTY07MAR2422400CE|||41621|||BUY|||NFO|||LIMIT|||INTRADAY|||DAY|||130|||0|||0|||50|||XXXXXX";
					    $newjob=$v1['acc_name']."|||NORMAL|||".$jobdata['orderData']['tradingsymbol']."|||".$jobdata['orderData']['symboltoken']."|||".$jobdata['orderData']['transactiontype']."|||".$jobdata['orderData']['exchange']."|||".$jobdata['orderData']['ordertype']."|||".$jobdata['orderData']['producttype']."|||".$jobdata['orderData']['duration']."|||".$jobdata['orderData']['price']."|||".$jobdata['orderData']['squareoff']."|||".$jobdata['orderData']['stoploss']."|||".$qty."|||XXXXXX|||".$automation_id."|||".$acc_id."|||".$mast_order."|||".$jobdata['orderData']['cancelsize']."|||".$jobdata['orderData']['status']."|||".$jobdata['order-status'];
					    $redis->rpush("HFT_PROCESS_ORDERS",$newjob);
				    }
			    }
		    }
	    }
    }

    function process_hft_jobs($redis)
    {
	#$sql="select * from hft_trading_details a  left join hft_trading_master b on a.hft_trading_id=b.id where trading_status=1";
	$sql="select *,c.name as acc_name,a.id as hft_trd_id from hft_trading_details a  left join hft_trading_master b on a.hft_trading_id=b.id left join hft_trading_account_master c on REPLACE(JSON_EXTRACT(a.trade_parameters,\"$.master_acc\"),'\"','')=c.id  where trading_status=1;";
        print($sql);
        $res=$this->db->query($sql);
        $result=$res->result_array();
	if(!$result){
		return 1;
	}
	foreach($result as $k=>$v){
		#print_r($v);
		$det=json_decode($v['trade_parameters'],true);
		foreach($det['details'] as $k1=>$v1){
			$sql="SELECT * FROM hft_trading_account_master where id=".$v1['acc_id'];
			$res=$this->db->query($sql);
			$result=$res->result_array();
			$det['details'][$k1]['acc_name']=$result[0]['name'];
		}
		$json_data=json_encode($det['details']);
		$redis->set("HFT_AUTOMATION_".$v['hft_trd_id']."_".$v['acc_name'],$json_data);
		#print_r($det);exit;
		$cli=" ps -ef | grep 'hft_order_websocket.py ".$v['acc_name']."' | grep -v grep  | wc -l";
		$output=shell_exec($cli);
		if($output == "0"){
			$cli="nohup python3 ./python_scripts/hft_order_websocket.py ".$v['acc_name']." >> /tmp/order_ws.log &";
			$output=shell_exec($cli);
		}
		#print_r(json_decode($v['trade_parameters']));
	}
    }

    function update_configs_redis($redis)
    {
	$sql="SELECT * FROM hft_trading_account_master";
	$res=$this->db->query($sql);
	$result=$res->result_array();
	foreach($result as $k=>$v){
		$redis->hset("HFT_ACC_DETAILS",$v['name']."_TOTP_SECRET",$v['totp']);
		$redis->hset("HFT_ACC_DETAILS",$v['name']."_MPIN",$v['att1']);
	}
    }

    function refresh_jwttoken_token($redis)
    {
        $headers = array('Content-Type: application/json', 'Accept: application/json', 
                            'X-UserType: USER', 'X-SourceID: WEB', 'X-ClientLocalIP: 3.111.60.101', 
                            'X-ClientPublicIP: 3.111.60.101', 'X-PrivateKey: ZC8RHDsr','X-MACAddress: 02:ee:82:14:4f:ea');
	$url=$this->config->config['urls']['profile_url'];
	$jwtToken=$redis->get("jwtToken");

        if ($jwtToken!='') {
            array_push($headers, "authorization: Bearer $jwtToken");
	}

	$ref_url=$this->config->config['urls']['refresh_url'];
	$ref_code=$redis->get("refreshToken");
        $jsonData = json_encode(array('refreshToken' => $ref_code));
        $curl = curl_init();
	curl_setopt($curl, CURLOPT_URL, $ref_url);
        curl_setopt($curl, CURLOPT_POSTFIELDS, $jsonData);
        curl_setopt($curl, CURLOPT_HEADEROPT, CURLHEADER_UNIFIED);
        curl_setopt($curl, CURLOPT_HTTPHEADER, $headers);
        curl_setopt($curl, CURLOPT_POST, 1);
        curl_setopt($curl, CURLOPT_RETURNTRANSFER, 1);
        $result = curl_exec($curl);
        $http_status = curl_getinfo($curl, CURLINFO_HTTP_CODE);
        $res=json_decode($result,true);
	#print_r($res);
	if($res['status']){
		$jwtToken=$res['data']['jwtToken'];
		$refreshToken=$res['data']['refreshToken'];
		$feedToken=$res['data']['feedToken'];
		$redis->set("jwtToken",$jwtToken);
		$redis->set("refreshToken",$refreshToken);
		$redis->set("feedToken",$feedToken);
	}else{
		print "Some Error in Logging.";
	}
	return $jwtToken;

    }

    function get_astha_historical_data($redis, $acc_no, $job)
    {
	    $url=$this->config->config['urls']['astha_base_url']."/data/history?exchange=".$job[1]."&token=".$job[2]."&to=".strtotime($job[5])."&from=".strtotime($job[4])."&resolution=".$job[3];
	    $token=$redis->get($acc_no."_jwtToken");
	    $headers = array('Authorization: Bearer '.$token,'Content-Type: application/json');
	    $res=$this->get_curl_response_post($url,$headers,"GET");
	    #print($url."\n");
	    #print_r($res);
            $file = fopen("/tmp/load_data.csv","w");
	    foreach($res['t'] as $k=>$v){
		    fwrite($file,"NULL,'".date("Y-m-d H:i:s",$v)."','".$job[6]."','".$job[2]."','".$res['o'][$k]."',".$res['h'][$k].",".$res['l'][$k].",'".$res['c'][$k]."','".$res['v'][$k]."'\n");
	    }
	    fclose($file);

	    $sql="LOAD DATA LOCAL INFILE '/tmp/load_data.csv' IGNORE INTO TABLE astha_daily_equity_data FIELDS TERMINATED BY ',' ENCLOSED BY \"'\" LINES TERMINATED BY '\n'";
	    #print($sql);
	    $this->db->query($sql);
    }

    function get_astha_instruments($redis, $acc_no)
    {
	    $url=$this->config->config['urls']['astha_base_url']."/data/instruments";
	    $token=$redis->get($acc_no."_jwtToken");
	    $headers = array('Authorization: Bearer '.$token,'Content-Type: application/json');
	    $res=$this->get_curl_response_post($url,$headers,"GET");
	    $file="/tmp/astha_script";
	    file_put_contents($file,$res);
	    $sql="LOAD DATA LOCAL INFILE '$file' IGNORE INTO TABLE astha_script_list FIELDS TERMINATED BY ',' ENCLOSED BY \"'\" LINES TERMINATED BY '\n' IGNORE 1 LINES (token,exchange,nse_symbol,instrument_name,series,expiry_date,option_type,strike_price,tick,lot_size) SET id=NULL";
	    $this->db->query($sql);
	    unlink($file);

    }

    function login_astha_trade($redis,$acc_no,$totp)
    {
	$headers = array('x-api-key: '.$this->config->config['ASTHA'][$acc_no]['API_KEY']);
	$url=$this->config->config['urls']['astha_base_url']."/user/login";

	$data=array('client_code' => $acc_no, 'password' => $this->config->config['ASTHA'][$acc_no]['PASS'], 'application_id' => $this->config->config['ASTHA'][$acc_no]['APP_ID'],'totp' => $totp);

	$res=$this->get_curl_response_post($url,$headers,"POST",$data);

	if($res['status'] == 'success'){
		$token=$res['data']['access_token'];
		$redis->set($acc_no."_jwtToken",$token);
		return true;
	}else{
		return false;
	}
    }
    function get_curl_response_post($url,$headers,$req_type,$data=array())
    {
	$jsonData = json_encode($data);
        $curl = curl_init();
        curl_setopt($curl, CURLOPT_URL, $url);
        curl_setopt($curl, CURLOPT_HEADEROPT, CURLHEADER_UNIFIED);
	curl_setopt($curl, CURLOPT_HTTPHEADER, $headers);
	if($req_type == "POST"){
		curl_setopt($curl, CURLOPT_POSTFIELDS, $jsonData);
		curl_setopt($curl, CURLOPT_POST, 1);
	}
        curl_setopt($curl, CURLOPT_RETURNTRANSFER, 1);
        $result = curl_exec($curl);
        $http_status = curl_getinfo($curl, CURLINFO_HTTP_CODE);
        $res=json_decode($result,true);
	#print_r($headers);
	#print_r($data);
	#print_r($url);
	#print_r($result."\n");
	#print_r($res);
	if (json_last_error() === 0) {
		return $res;
	}else{
		return $result;
	}
	#return $res;
    }

    function get_curl_output($url, $data, $jwtToken='',$redis, $req_type="POST")
    {
        $headers = array('Content-Type: application/json', 'Accept: application/json', 
                            'X-UserType: USER', 'X-SourceID: WEB', 'X-ClientLocalIP: 3.111.60.101', 
                            'X-ClientPublicIP: 3.111.60.101', 'X-PrivateKey: ZC8RHDsr','X-MACAddress: 02:ee:82:14:4f:ea');
        
        if ($jwtToken!='') {
            array_push($headers, "authorization: Bearer $jwtToken");
	}
	#print_r($data);
	#print "Calling $url\n";
        $jsonData = json_encode($data);
        $curl = curl_init();
        curl_setopt($curl, CURLOPT_URL, $url);
        curl_setopt($curl, CURLOPT_HEADEROPT, CURLHEADER_UNIFIED);
        curl_setopt($curl, CURLOPT_HTTPHEADER, $headers);
	if($req_type == "POST"){
		curl_setopt($curl, CURLOPT_POSTFIELDS, $jsonData);
		curl_setopt($curl, CURLOPT_POST, 1);
	}
        curl_setopt($curl, CURLOPT_RETURNTRANSFER, 1);
        $result = curl_exec($curl);
        $http_status = curl_getinfo($curl, CURLINFO_HTTP_CODE);
        $res=json_decode($result,true);
	#print_r($res);
	#print_r($jsonData);
	#exit;
	#print($res['status']);exit;
        if($res['status'] != "1"){
	    print "Failed getting data, trying auth again.\n";
            if($res['errorCode'] == "AG8001" || $res['errorCode'] == "AG8002" || $res['errorCode'] == "AG8003"){
		#print "I am in.";
	        $ref_code=$redis->get("refreshToken");
		$ref_url=$this->config->config['urls']['refresh_url'];
		$result=$this->get_curl_output($ref_url,array('refreshToken' => $ref_code),$jwtToken,$redis);
		#print_r($result);
		#exit;
		if($result['success']){
			$jwtToken=$result['data']['jwtToken'];
			$refreshToken=$result['data']['refreshToken'];
			$feedToken=$result['data']['feedToken'];
			$redis->set("jwtToken",$jwtToken);
			$redis->set("refreshToken",$refreshToken);
			$redis->set("feedToken",$feedToken);
			return $this->get_curl_output($url, $data, $jwtToken,$redis);
		}else{
			print "Some Error in Logging.";
		}
	    }
        }
	return $res;
    }


    function get_normal_curl_output($url, $data=array())
    {
        $headers = array('Content-Type: application/json', 'Accept: application/json', 
                            'X-UserType: USER', 'X-SourceID: WEB', 'X-ClientLocalIP: 3.111.60.101', 
                            'X-ClientPublicIP: 3.111.60.101', 'X-PrivateKey: ZC8RHDsr','X-MACAddress: 02:ee:82:14:4f:ea');
        
        $curl = curl_init();
        curl_setopt($curl, CURLOPT_URL, $url);
        curl_setopt($curl, CURLOPT_HEADEROPT, CURLHEADER_UNIFIED);
        curl_setopt($curl, CURLOPT_HTTPHEADER, $headers);
        curl_setopt($curl, CURLOPT_RETURNTRANSFER, 1);
        $result = curl_exec($curl);
        $http_status = curl_getinfo($curl, CURLINFO_HTTP_CODE);
        $res=json_decode($result,true);
	return $res;
    }

    function update_angel_stock_data($redis, $data)
    {

        $result=$this->fetch_stock_data($redis,$data);
        if(!$result){
            print "Data Not Found";
	}
	#print_r($result);exit;
        if($result['status']){
            foreach($result['data'] as $val){
                $i = new DateTime(substr($val[0],0,10));
                $adate=$i->format('Ymd');
                $sql="INSERT IGNORE INTO angel_nse_equities_day values(NULL,$adate,'$data[6]',$data[2],$val[1],$val[2],$val[3],$val[4],$val[5])";
                #print($sql);
                $res=$this->db->query($sql);
            }
        }
        sleep(1);
    }

    function fetchall_angel_daily_candle_data($redis)
    {
        $sql="select script_token,script_name from angel_script_list where exchange='NSE' and script_code like '%-EQ'";
        $date_ranges=array(
                    0 => array('start' => '1995-01-01 09:00', 'end' => '2000-01-01 03:30'),
                    1 => array('start' => '2000-01-01 09:00', 'end' => '2005-01-01 03:30'),
                    2 => array('start' => '2005-01-01 09:00', 'end' => '2010-01-01 03:30'),
                    3 => array('start' => '2010-01-01 09:00', 'end' => '2015-01-01 03:30'),
                    4 => array('start' => '2015-01-01 09:00', 'end' => '2020-01-01 03:30'),
                    5 => array('start' => '2020-01-01 09:00', 'end' => '2021-05-31 03:30')
        );
        $res=$this->db->query($sql);
        $result=$res->result_array();
        if(!$result){
            return "No Scripts Data Found.";
        }

        foreach($result as $val){
            foreach($date_ranges as $v){
                $str="FETCH_ANGEL_STOCK_DATA_DAY|||NSE|||".$val['script_token']."|||ONE_DAY|||".$v['start']."|||".$v['end']."|||".$val['script_name'];
                $redis->rpush("HFT_JOB_QUEUE",$str);
            }
        }
    }

    function update_angel_stock_data_generic($redis, $acc_type, $click, $data)
    {
		$result=$this->fetch_stock_data($redis,$data,$acc_type);
			if(!$result){
				print "Data Not Found\n";
			}
		$this->db->db_debug = false;
		$table_name=$data[8];

		#print_r($result);
		#exit;
		if($result['status'] && $result['data'] != Null){
			if($data[7] == "click"){
				$ins_data=array();
				$table_name="hft_db_data.".$table_name;
				foreach($result['data'] as $val){
					$i = new DateTime(substr($val[0],0,10));
					$adate=$i->format('Y-m-d');
					$sql="select count(1) as total from $table_name where symbol_code='".$data[2]."' AND adate='".$adate."'";
					#print($sql."\n");
					$click_state=$click->select($sql); 
					$tres=$click_state->rows();
					if($tres[0]['total'] == 0){
						$ins_data[] =array('adate' => $adate, 'nse_symbol' => $data[6], 'symbol_code' => $data[2], 'open' => $val[1], 'high' => $val[2], 'low' => $val[3], 'close' => $val[4], 'total_traded_qty' => $val[5]);
					}
				}
				#print_r($ins_data);
				if($ins_data){
					$click->insert($table_name,$ins_data);
				}
			}else{
				foreach($result['data'] as $val){
					$i = new DateTime(substr($val[0],0,10));
					$adate=$i->format('Y-m-d H:i:00');
					$sql="INSERT IGNORE INTO $table_name values(NULL,'$adate','$data[6]',$data[2],$val[1],$val[2],$val[3],$val[4],$val[5])";
					#print($sql)."\n";
					$this->db->query($sql);
				}
			}

		}
		sleep(1);
    }

    function update_angel_stock_data_1min_click($redis, $click, $data, $acc_type)
    {
	$result=$this->fetch_stock_data($redis,$data,$acc_type);
        if(!$result){
            print "Data Not Found\n";
        }
	$this->db->db_debug = false;
	#print_r($result);
	#exit;
	if($result['status'] && $result['data'] != Null){
	    if($data[7] == "click"){
		    $ins_data=array();
		    $table_name="hft_db_data.angel_nse_equities_1min";
		    foreach($result['data'] as $val){
			    $i = new DateTime(substr($val[0],0,19));
			    $adate=$i->format('Y-m-d H:i:00');
			    $ins_data[] =array('adate' => $adate, 'nse_symbol' => $data[6], 'symbol_code' => $data[2], 'open' => $val[1], 'high' => $val[2], 'low' => $val[3], 'close' => $val[4], 'total_traded_qty' => $val[5]);
		    }
		    if($ins_data){
			    $click->insert($table_name,$ins_data);
		    }
	    }else{
		    foreach($result['data'] as $val){
			    $i = new DateTime(substr($val[0],0,19));
			    $adate=$i->format('Y-m-d H:i:00');
			    $sql="INSERT IGNORE INTO angel_daily_equity_data_mem values(NULL,'$adate','$data[6]',$data[2],$val[1],$val[2],$val[3],$val[4],$val[5])";
			    #print($sql."\n");
			    $this->db->query($sql);
		    }
	    }

	}
	sleep(1);
    }
   
    function process_stockmock_data($redis, $arr, $clickdb)
    {
		$csv_file="/var/lib/mysql-files/clickload".time();
		$fp = fopen($csv_file, 'w');

	    #$arr=json_decode($result, true);
	    #print_r($arr);
	    $dt=$arr['cur_date'];
	    $ti=$arr['cur_time'];
	    $symbol='NIFTY';
	    $date=time();
	    foreach($arr['finalResult'] as $k=> $v){
		    foreach($v as $k1=>$v1){
			    $spot=$v1['s'];
			    $fut=$v1['f'];
			    $open=$v1['do'];
			    foreach($v1['c'] as $v2){
				    $strk=$v2[0];
				    if(isset($v2[1])){
					    $tmp_arr=explode("-",$v2[1]);
					    if(isset($tmp_arr[1])){
						    $call_ltp=$tmp_arr[1];
					    }else{
						    $call_ltp=0;
					    }
				    }else{
					$call_ltp=0;
				    }
				    if(isset($v2[2])){
					    $tmp_arr=explode("-",$v2[2]);
					    if(isset($tmp_arr[1])){
						    $put_ltp=$tmp_arr[1];
					    }else{
						    $put_ltp=0;
					    }
				    }else{
					$put_ltp=0;
				    }
				    #print "$dt,$ti,$k1,$spot,$fut,$open,$strk,$call_ltp,$put_ltp\n";
				    $i = new DateTime($dt." ".$ti);
				    $adate = $i->format('Y-m-d H:i:00');
				    fputcsv($fp, array($adate,$symbol, $k1,$spot,$fut,$open,$strk,$call_ltp,$put_ltp,$date));
			    }
		    
		    }
	    }
			fclose($fp);
			exec("cat $csv_file | clickhouse-client --port 9000 --query 'insert into hft_db_data.angel_nse_iv_data FORMAT CSV'");
			#unlink($csv_file);
    }


    function process_data_jobs_clickhouse($redis, $result, $clickdb)
    {
	    $date=time();

		$csv_file="/var/lib/mysql-files/clickload".time();
        if($result['status'] && $result['data'] != Null){
			$fp = fopen($csv_file, 'w');
            $table_name = $result['target_tablename'];
            $insert_data = [];
            foreach($result['data'] as $val){
                #$i = new DateTime(substr($val[0],0,19));
                $i = new DateTime($val[0]);
                $adate = $i->format('Y-m-d H:i:00');
				fputcsv($fp, array($adate, $result['scr_code'], $result['symboltoken'], $val[1], $val[2], $val[3], $val[4], $val[5],$date));
	    }
			fclose($fp);
			exec("cat $csv_file | clickhouse-client --port 9000 --query 'insert into hft_db_data.".$table_name." FORMAT CSV'");
			unlink($csv_file);
        }
    }

	function process_bulk_data_jobs_clickhouse($clickdb, $redis)
    {
	    $date=time();

		$csv_file="/var/lib/mysql-files/clickload".time();
		$fp = fopen($csv_file, 'w');
		$table_name="angel_nse_iv_data_daily";
		$i=0;
		while($job = $redis->lpop("PROCESS_DATA_BULK"))
		{
			$i++;
			$values=json_decode($job, true);
			#print_r($values);
			unset($values['queue_name']);
			unset($values['action']);
			array_push($values, $date);
			fputcsv($fp, array_values($values));
		}

		fclose($fp);
		if($i > 0){
			exec("cat $csv_file | clickhouse-client --port 9000 --query 'insert into hft_db_data.".$table_name." FORMAT CSV'");
		}
		#print($csv_file."\n");
		unlink($csv_file);
    }

    function process_data_jobs($redis, $result, $clickdb)
    {
		$csv_file = tempnam("/var/lib/mysql-files/", 'data_angel');
		$fp = fopen($csv_file, 'w');

		if($result['status'] && $result['data'] != Null){
			$table_name = $result['target_tablename'];
			foreach($result['data'] as $val){
				$i = new DateTime(substr($val[0],0,19));
				$adate=$i->format('Y-m-d H:i:00');
				fputcsv($fp, array($adate, $result['scr_code'], $result['symboltoken'], $val[1], $val[2], $val[3], $val[4], $val[5]));
			}
			fclose($fp);
			chmod($csv_file,0755);
			$sql = "LOAD DATA INFILE '".$csv_file."' IGNORE INTO TABLE ".$table_name." FIELDS TERMINATED BY ',' ENCLOSED BY '\"' LINES TERMINATED BY '\n' (adate, angel_symbol, angel_script_code, open, high, low, close, total_traded_qty)";
			$this->db->query($sql);
			#print($sql);
		}
		unlink($csv_file);
    }




	function process_data_jobs_iv($redis, $result, $clickdb)
    {
		$csv_file = tempnam("/var/lib/mysql-files/", 'data_angel');
		$fp = fopen($csv_file, 'w');

		if($result['status'] && $result['data'] != Null){
			$i = new DateTime();
			$adate=$i->format('Y-m-d H:i:00');
			$table_name = $result['target_tablename'];
			foreach($result['data'] as $val){
				fputcsv($fp, array($adate, $val['name'], $val['expiry'], $val['strikePrice'], $val['optionType'], $val['delta'], $val['gamma'], $val['theta'], $val['vega'], $val['impliedVolatility'], $val['tradeVolume']));
			}
			fclose($fp);
			chmod($csv_file,0755);
			$sql = "LOAD DATA INFILE '".$csv_file."' IGNORE INTO TABLE ".$table_name." FIELDS TERMINATED BY ',' ENCLOSED BY '\"' LINES TERMINATED BY '\n' (adate, angel_symbol, expiry, strike_price, option_type, delta, gamma, theta, vega, imp_v, total_traded_qty)";
			$this->db->query($sql);
			#print($sql);
		}
		unlink($csv_file);
		$this->push_iv_data_to_sheet($clickdb,"NIFTY", "07NOV2024");
    }

	function process_data_jobs_iv_delayed($redis, $result, $clickdb)
    {
		$csv_file = tempnam("/var/lib/mysql-files/", 'data_angel');
		$fp = fopen($csv_file, 'w');

		if($result['status'] && $result['data'] != Null){
			$i = new DateTime();
			$adate=$i->format('Y-m-d H:i:00');
			$table_name = $result['target_tablename'];
			foreach($result['data'] as $val){
				fputcsv($fp, array($adate, $val['name'], $val['expiry'], $val['strikePrice'], $val['optionType'], $val['delta'], $val['gamma'], $val['theta'], $val['vega'], $val['impliedVolatility'], $val['tradeVolume']));
			}
			fclose($fp);
			chmod($csv_file,0755);
			$sql = "LOAD DATA INFILE '".$csv_file."' IGNORE INTO TABLE ".$table_name." FIELDS TERMINATED BY ',' ENCLOSED BY '\"' LINES TERMINATED BY '\n' (adate, angel_symbol, expiry, strike_price, option_type, delta, gamma, theta, vega, imp_v, total_traded_qty)";
			$this->db->query($sql);
			#print($sql);
		}
		unlink($csv_file);

		$key_name=$result['key_name'];
		$count=$redis->incr($key_name);
		if($count == 5){
			$redis->del($key_name);
			#$this->push_iv_data_to_sheet_delayed($clickdb, $redis, "NIFTY", "07NOV2024");
		}
		$redis->expire($key_name,60);
    }

    function process_ltp_data($redis, $result)
    {
		if($result['status'] && $result['data'] != Null){
			foreach($result['data']["fetched"] as $v){
				$sql="INSERT INTO angel_nse_ltp_data values(NULL,'".$v['tradingSymbol']."',".$v['symbolToken'].",".$v['open'].",".$v['high'].",".$v['low'].",".$v['close'].",".$v['ltp'].",".$v['percentChange'].",0) ON DUPLICATE KEY update open=".$v['open'].", close=".$v['close'].", high=".$v['high'].", low=".$v['low'].", ltp=".$v['ltp'].", pctchange=".$v['percentChange'];
				#print($sql."\n");
				$this->db->query($sql);
			}
		}
    }

    function update_angel_stock_data_1min($redis, $data)
    {
        $result=$this->fetch_stock_data($redis,$data);
        if(!$result){
            print "Data Not Found\n";
        }
	    $this->db->db_debug = false;
        if($result['status']){
            foreach($result['data'] as $val){
                $table_name="__angel_nse_equities_1min_".strtolower($data[6][0]);

                #$i = new DateTime(substr($val[0],0,10));
                #$adate=$i->format('Ymd');
                $sql="INSERT IGNORE INTO $table_name values(NULL,'$val[0]','$data[6]',$data[2],$val[1],$val[2],$val[3],$val[4],$val[5])";
                if(!@$this->db->query($sql))
                {
                    $error = $this->db->error();
		    if($error = 1146){
			print "In Table Error: Creating Table $table_name\n";
                        $create_sql = "CREATE TABLE `$table_name` (
                            `id` int(11) unsigned NOT NULL AUTO_INCREMENT,
                            `adate` datetime,
                            `angel_symbol` varchar(64) DEFAULT NULL,
                            `angel_script_code` int(11) DEFAULT NULL,
                            `open` float(12,2) DEFAULT '0.00',
                            `high` float(12,2) DEFAULT '0.00',
                            `low` float(12,2) DEFAULT '0.00',
                            `close` float(12,2) DEFAULT '0.00',
                            `total_traded_qty` float(16,2) unsigned NOT NULL,
                            PRIMARY KEY (`id`),
                            UNIQUE KEY `script_date` (`adate`,`angel_script_code`)
                          ) ENGINE=MyISAM DEFAULT CHARSET=latin1;";

                        $this->db->query($create_sql);
                        $this->db->query($sql);
                    }
                }
            }
        }
        sleep(1);
    }

    function fetchall_angel_1min_candle_data($redis)
    {
        $sql="select script_token,script_name from angel_script_list where exchange='NSE' and script_code like '%-EQ'";
        $res=$this->db->query($sql);
        $result=$res->result_array();
        if(!$result){
            return "No Scripts Data Found.\n";
        }
        $start_date="2016-10-01";
        $end_date=date("Y-m-d");

        foreach($result as $val){
		$begin = new DateTime($start_date);
		$end = new DateTime($end_date);
		$k=0;
            for($i = $begin; $i <= $end; $k++){
                $cur_date = $i->format("Y-m-d 09:00");
                $i->modify('+25 day');
                $end_date_x = $i->format("Y-m-d 03:30");
                $str="FETCH_ANGEL_DATA_1MIN|||NSE|||".$val['script_token']."|||ONE_MINUTE|||".$cur_date."|||".$end_date_x."|||".$val['script_name'];
                $redis->rpush("HFT_JOB_QUEUE",$str);
            }
        }
    }
	function generate_date_range($year = null,$month = null, $date = null, $tf= "ONE_MINUTE") {
		print "Group for $year => $month => $date\n";
		if ($date) {
			// If a specific date is provided, return an array with that date as both start and end
			$formatted_date = date('Y-m-d', strtotime($date));
			return [['start_date' => $formatted_date, 'end_date' => $formatted_date]];
		} elseif ($month && $year) {
			// If month and year are provided, divide the month into seven-day segments
			$start_date = new DateTime(sprintf('%04d-%02d-01', $year, $month));
			$end_date = new DateTime(date('Y-m-t', $start_date->getTimestamp()));
			$date_ranges = [];

			while ($start_date <= $end_date) {
				$segment_end = clone $start_date;
				$segment_end->modify('+6 days');

				if ($segment_end > $end_date) {
					$segment_end = $end_date;
				}

				$date_ranges[] = [
					'start_date' => $start_date->format('Y-m-d'),
					'end_date' => $segment_end->format('Y-m-d')
				];

				$start_date->modify('+7 days');
			}

			return $date_ranges;
		} elseif ($year) {
			// If only year is provided, divide the year into seven-day segments
			$start_date = new DateTime(sprintf('%04d-01-01', $year));
			$end_date = new DateTime(sprintf('%04d-12-31', $year));
			$date_ranges = [];
			if($tf == "ONE_DAY"){
				$date_ranges[] = [
					'start_date' => $start_date->format('Y-m-d'),
					'end_date' => $end_date->format('Y-m-d')
				];
			}else{
			while ($start_date <= $end_date) {
				$segment_end = clone $start_date;
				$segment_end->modify('+6 days');

				if ($segment_end > $end_date) {
					$segment_end = $end_date;
				}

				$date_ranges[] = [
					'start_date' => $start_date->format('Y-m-d'),
					'end_date' => $segment_end->format('Y-m-d')
				];

				$start_date->modify('+7 days');
			}
			}

			return $date_ranges;
		} else {
			print "In Else";
			$formatted_date = date('Y-m-d');
			return [['start_date' => $formatted_date, 'end_date' => $formatted_date]];
		}
	}

    function download_stock_data_generic($redis, $db, $tf, $stocks_type, $queue, $table_name,$dt, $year,$month)
    {
		if($stocks_type == "CASH"){
			$sql="select script_token,script_name as script_code,exchange from angel_script_list where exchange='NSE' and script_code like '%-EQ' and script_code not like '%NSETEST-EQ' order by script_code";
		}elseif(in_array($stocks_type, array("FUTIDX"))){
			#$sql="select script_token,STR_TO_DATE(script_expiry, '%d%b%Y'), exchange , script_name, script_expiry, concat(script_name,'_',script_expiry) as script_code  from angel_script_list  where exchange IN('NFO','BFO') and script_type='FUTIDX' and script_name IN ('NIFTY','BANKNIFTY') and DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'),'%b') = DATE_FORMAT(NOW(),'%b') order by STR_TO_DATE(script_expiry, '%d%b%Y')";
			$sql="SELECT 
    asl.script_token,
    STR_TO_DATE(asl.script_expiry, '%d%b%Y') AS expiry_date,
    asl.exchange,
    asl.script_name,
    asl.script_expiry,
    CONCAT(asl.script_name, '_', asl.script_expiry) AS script_code
FROM angel_script_list asl
WHERE 
    asl.exchange IN ('NFO', 'BFO') 
    AND asl.script_type = 'FUTIDX' 
    AND asl.script_name IN ('NIFTY', 'BANKNIFTY', 'FINNIFTY', 'BANKEX', 'SENSEX', 'MIDCPNIFTY')
    AND UNIX_TIMESTAMP(STR_TO_DATE(asl.script_expiry, '%d%b%Y')) > UNIX_TIMESTAMP(NOW())
    AND STR_TO_DATE(asl.script_expiry, '%d%b%Y') = (
        SELECT MIN(STR_TO_DATE(script_expiry, '%d%b%Y'))
        FROM angel_script_list
        WHERE 
            exchange IN ('NFO', 'BFO') 
            AND script_type = 'FUTIDX' 
            AND script_name = asl.script_name
            AND UNIX_TIMESTAMP(date_add(STR_TO_DATE(script_expiry, '%d%b%Y'), INTERVAL 18 HOUR) > UNIX_TIMESTAMP(NOW())
    )
LIMIT 6;
";

		}elseif(in_array($stocks_type, array("FUTSTK","OPTIDX","OPTSTK"))){
			$sql="select * from angel_script_list where exchange='NFO' and script_type='$stocks_type' order by 3";
		}elseif($stocks_type == "INDEX"){
			$sql="select script_token,script_name as script_code,exchange from angel_script_list where script_type='AMXIDX' and script_token IN (99926000,99926008, 99926009, 99926029,99926030 , 99926023, 99926029, 99919000, 99926020, 99926018, 99926022,99926037,99919012,99926017) order by 2";
		}else{
			$sql="select script_token,script_name as script_code,exchange from angel_script_list where script_token IN ($stocks_type) order by 2";
		}
		#print $sql."\n";
		$res=$this->db->query($sql);
		$result=$res->result_array();
		if(!$result){
			return "No Scripts Data Found.\n";
		}

		$dates = $this->generate_date_range($year, $month, $dt, $tf);
		foreach($dates as $date){
			foreach($result as $val){
				if($stocks_type == "FUTIDX"){
					$j=array("action" => "fetch_angel_data", "exchange" => $val["exchange"], "symboltoken" => $val["script_token"], "scr_code" => $val["script_name"], "interval" => $tf, "fromdate" => $date['start_date']." 09:00", "todate" => $date['end_date']." 22:30", "return_params" => array("symboltoken" => $val["script_code"], "scr_code" => $val["script_name"], "action" => "process_data_jobs_clickhouse", "target_tablename" => $table_name));
				}else{
					$j=array("action" => "fetch_angel_data", "exchange" => $val["exchange"], "symboltoken" => $val["script_token"], "scr_code" => $val["script_code"], "interval" => $tf, "fromdate" => $date['start_date']." 09:00", "todate" => $date['end_date']." 22:30", "return_params" => array("symboltoken" => $val["script_token"], "scr_code" => $val["script_code"], "action" => "process_data_jobs_clickhouse", "target_tablename" => $table_name));
				}
				$json=json_encode($j);
				$redis->rpush($queue, $json);
			}
		}
    }

    function download_stock_data($redis, $db, $dt, $tf, $stocks_type, $queue)
    {
	if($stocks_type == "NIFTY50"){
		#$sql="select script_token,script_name as script_code,exchange from angel_script_list where exchange='NSE' and script_code like '%-EQ' and script_name in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST' order by 1) order by script_name";
	        $sql="select script_token,script_name as script_code,exchange from angel_script_list where exchange='NSE' and script_code like '%-EQ' and script_name in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST' order by 1)  union all select script_token,script_name as script_code,exchange from angel_script_list where script_type='AMXIDX' and script_token IN (99926000,99926008, 99926009, 99926029,99926030 , 99926023, 99926029, 99919000, 99926020, 99926018, 99926022) order by 2";
	}elseif(in_array($stocks_type, array("FUTIDX","FUTSTK","OPTIDX","OPTSTK"))){
		$sql="select exchange, script_token, script_code  from angel_script_list where exchange='NFO' and script_type='$stocks_type' order by 3";
	}else{
		$sql="select script_token,script_name as script_code,exchange from angel_script_list where exchange='NSE' and script_code like '%-EQ' and script_name not in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type = 'FUTSTK' and script_name not like '%1NSETEST' order by 1) and script_name not like '%1NSETEST' order by script_name";
	}
	print $sql."\n";
        $res=$this->db->query($sql);
        $result=$res->result_array();
        if(!$result){
            return "No Scripts Data Found.\n";
	}

	$end_date=date("Y-m-d H:i");
	$start_date=date("Y-m-d H:i", strtotime('-5 minutes', strtotime($end_date)));

	if(!$dt){
		$dt=date("Y-m-d");
	}
        foreach($result as $val){
		#print "In For Loop\n";
		$j=array("action" => "fetch_angel_data", "exchange" => $val["exchange"], "symboltoken" => $val["script_token"], "scr_code" => $val["script_code"], "interval" => $tf, "fromdate" => $dt." 09:00", "todate" => $dt." 15:30", "return_params" => array("symboltoken" => $val["script_token"], "scr_code" => $val["script_code"], "action" => "process_data_jobs", "target_tablename" => "angel_daily_equity_data_mem"));
		$json=json_encode($j);
		$redis->rpush("HFTP_P2_JOB_QUEUE", $json);
	}
    }

    function clean_sheets()
    {
		$spreadsheetId = '18T1xhqbnJ3RNC16N-g84NZ7Y8G6X6ZhaY3fViL4ses8';
		$tabs = array("NIFTY50_sqr!A3:F999","Nifty50_S!A3:G300","Nifty50_S!J3:L379","Nifty50Detailed!A3:F400","FUTIDX_S!A3:G50","FutIdxDetailed!A3:F400","OthStocksDetailed!A3:F400","OthStocks_S!A3:G2000");
		#$tabs=array("FutIdxDetailed!A3:F400");
		foreach($tabs as $v){
			$service=$this->get_gsheet_handle();
			$clear = new \Google_Service_Sheets_ClearValuesRequest();
			$service->spreadsheets_values->clear($spreadsheetId, $v, $clear);
		}
		$spreadsheetId="1hOVkIDEn4hBEywQx9-GXV3urxY8bq9Lb9PojTWwLtjY";
		$tabs=array("TodayTrades!A2:D1000");
		foreach($tabs as $v){
			$service=$this->get_gsheet_handle();
			$clear = new \Google_Service_Sheets_ClearValuesRequest();
			$service->spreadsheets_values->clear($spreadsheetId, $v, $clear);
		}
		$sql="SELECT distinct(date(adate)) as dt from angel_daily_equity_data_mem order by 1 desc limit 1 offset 1";
		$res=$this->db->query($sql);
		$result=$res->result_array();
		if($result){
			$sql="delete from angel_daily_equity_data_mem where date(adate) < '".$result[0]['dt']."'";
			$res=$this->db->query($sql);
		}
		$sql="truncate table angel_daily_options_data_3m";
		$res=$this->db->query($sql);
		$sql="truncate table angel_daily_options_data_5m";
		$res=$this->db->query($sql);
		$sql="truncate table angel_daily_options_data_15m";
		$res=$this->db->query($sql);
    }

    function update_gsheet_mooncycle($stocks_type="", $sim_type="moneyflow", $click_db, $redis)
    {
	    $dt1=date('Y-m-d' , strtotime("+1 days"));
	    if(date('N') == 7){
		    $dt2=date('Y-m-d' , strtotime("-2 days"));
		    $dt=date('Y-m-d', strtotime("+1 days"));
	    }elseif(date('N') == 6){
		    $dt2=date('Y-m-d' , strtotime("-1 days"));
		    $dt=date('Y-m-d', strtotime("+2 days"));
	    }elseif(date('N') == 5){
		    $dt2=date('Y-m-d');
		    $dt=date('Y-m-d', strtotime("+3 days"));
	    }else{
		    $dt2=date('Y-m-d');
		    $dt=date('Y-m-d', strtotime("+1 days"));
	    }
	    $end_date = date('Y-m-d', strtotime("-365 days"));

	    $sql="select adate,angel_symbol,open,high,low,close,total_traded_qty,angel_script_code from angel_daily_equity_data_mem where adate >= '$dt2 00:00:00' and adate < date_add('$dt2 00:00:00', INTERVAL 1 day) and angel_symbol in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST' order by 1) order by angel_symbol,adate";
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    $stocks=array();
	    foreach($result as $k=>$v){
		    $stocks[$v['angel_symbol']]=$v['angel_script_code'];
	    }

	    $sql="select nse_symbol,min(low) l ,max(high) h, argMin(adate,low) as ldate,argMax(adate,high) as hdate from hft_db_data.angel_nse_equities_daily where adate > '$end_date' group by nse_symbol order by nse_symbol";
	    $click_state=$click_db->select($sql); 
	    $tres=$click_state->rows();
	    if(!$tres){
		    return 0;
	    }
	    print "Got Stocks\n";
	    foreach($tres as $k=>$v){
		    $tres[$k]['hdate_arr']=$this->get_moon_dates($v['hdate']);	
		    $tres[$k]['ldate_arr']=$this->get_moon_dates($v['ldate']);	
	    }
	    print "Got Stocks Dates & Futures Dates\n";
	    $final1=array();
	    $final1[]=array("Last Updated",date("Y-m-d H:i:s"));
	    $final1[]=array("Futures Stocks Qualifying for : ".$dt);
	    $row_header=["Script","HighDay","LowDay","MoneyFlow"];
	    $final1[]=$row_header;
	    $final2=array();
	    $final2[]=array("Last Updated",date("Y-m-d H:i:s"));
	    $final2[]=array("Normal Stocks Qualifying for : ".$dt);
	    $row_header=["Script","HighDay","LowDay","MoneyFlow"];
	    $final2[]=$row_header;
	    $strategy_data=array('strategy_id' => 6,"strategy_type" => "VALIDATE");

	    $final=array();
	    $i=$j=4;
	    foreach($tres as $k=>$v){
		$is_dt=$this->check_moon_cycle($dt, $v['hdate_arr']);
		if($is_dt == 1){
			if($stocks[$v['nse_symbol']]){
				$strategy_data['stocks'][]=array('code' => $stocks[$v['nse_symbol']],'exchange' => 'NSE','stock_name' => $v['nse_symbol'],'order_type' => 'LONG');
				$final1[] = array($v['nse_symbol'],$v['hdate'],$v['ldate'],"=VLOOKUP(A".$i.",Nifty50_S!A3:C200,3,false)");
				$i++;
			}else{
				$final2[] = array($v['nse_symbol'],$v['hdate'],$v['ldate'],"=VLOOKUP(A".$j.",OthStocks_S!A3:C200,3,false)");
				$j++;
			}
		}
		$is_dt=$this->check_moon_cycle($dt, $v['ldate_arr']);
		if($is_dt == 1){
			if($stocks[$v['nse_symbol']]){
				$strategy_data['stocks'][]=array('code' => $stocks[$v['nse_symbol']],'exchange' => 'NSE','stock_name' => $v['nse_symbol'],'order_type' => 'LONG');
				$final1[] = array($v['nse_symbol'],$v['hdate'],$v['ldate'],"=VLOOKUP(A".$i.",Nifty50_S!A3:C200,3,false)");
				$i++;
			}else{
				$final2[] = array($v['nse_symbol'],$v['hdate'],$v['ldate'],"=VLOOKUP(A".$j.",OthStocks_S!A3:C200,3,false)");
				$j++;
			}
		}
	    }
	    $strategy_json=json_encode($strategy_data);
	    $redis->rpush("HFT_STRATEGY_P2",$strategy_json);
	    $spreadsheetId = '18T1xhqbnJ3RNC16N-g84NZ7Y8G6X6ZhaY3fViL4ses8';
	    $options = ['valueInputOption' => 'USER_ENTERED'];
	    $service=$this->get_gsheet_handle();
	    $valueRange = new \Google_Service_Sheets_ValueRange();
	    $valueRange->setValues($final1);
	    $service->spreadsheets_values->update($spreadsheetId, "MoonCycle!A1:D300", $valueRange, $options);
	    $service=$this->get_gsheet_handle();
	    $valueRange = new \Google_Service_Sheets_ValueRange();
	    $valueRange->setValues($final2);
	    $service->spreadsheets_values->update($spreadsheetId, "MoonCycle!F1:I2000", $valueRange, $options);

    }

    function check_moon_cycle($dt, $moon_arr)
    {
		$ret=0;
		foreach($moon_arr as $v){
			if($v == $dt){
				$ret=1;
			}
		}
		return $ret;
    }

    function get_moon_dates($dt)
    {
	    $mdates = array(29.53,41.76,51.14,59.06,66,83.52,88.5,106.47,118.12,135.32,147.65,172.18,177.18,206.71,219,236.24,265.77,278,295.3,324.83,354);
	    $out=array();
	    foreach($mdates as $v){
		$val=floor($v);
	    	$date = date('Y-m-d', strtotime("+$val day", strtotime($dt)));
		$out[]=$date;
	    }
	    return $out;
    }

    function generate_strategy_stocks($click_db, $redis,$strategy_type)
    {
	
    }

    function update_strategy_reports()
    {
	$sql="SELECT * from strategy_trade_log";
	$res=$this->db->query($sql);
	$result=$res->result_array();
	$final=array();
	foreach($result as $k=>$v){
		$strg_id=$v['system_id'];
		$final[$strg_id]['strg_id'] = $strg_id;
		if(isset($final[$strg_id]['total_trades'])){
			$final[$strg_id]['total_trades']++;
		}else{
			$final[$strg_id]['total_trades']=1;
		}

		if($v['trade_status'] == 1){
			if(isset($final[$strg_id]['closed_trades'])){
				$final[$strg_id]['closed_trades']++;
			}else{
				$final[$strg_id]['closed_trades']=1;
			}
		}else{
			if(isset($final[$strg_id]['open_trades'])){
				$final[$strg_id]['open_trades']++;
			}else{
				$final[$strg_id]['open_trades']=1;
			}
		}
		
	}
	#print_r($final);

    }

    function get_volume_levels($click_db, $level=5)
    {
	    $sheetId="1EU6OqcErJT5kkN4sOJ8qi5YMue0roWkb_kUGXb4v6xE";
	    $spreadsheetId = '18T1xhqbnJ3RNC16N-g84NZ7Y8G6X6ZhaY3fViL4ses8';

	    $sql="SELECT date(adate) as adate from angel_daily_equity_data_mem order by adate desc limit 1";
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    if($result){
		    $dt=$result[0]['adate'];
	    }else{
		    $dt=date("Y-m-d");
	    }
	    #$sql="select angel_symbol, concat(date_format(adate,'%Y-%m-%d %H-'),lpad(ceil((date_format(adate,'%i')+1)/5)*5,2,0)) as xmin, max(high),min(low),sum(total_traded_qty), SUBSTRING_INDEX(GROUP_CONCAT(open),",",1) as open,SUBSTRING_INDEX(GROUP_CONCAT(close),",",-1) as close from angel_daily_equity_data_mem where date(adate)='$dt' and angel_symbol in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST' order by 1) group by angel_symbol,xmin";
	    #$sql="select adate,angel_symbol,open,high,low,close,total_traded_qty,angel_script_code from angel_daily_equity_data_mem where date(adate)='$dt' and angel_symbol in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST' order by 1) order by angel_symbol,adate";
	    $sql="select angel_symbol, concat(date_format(adate,'%Y-%m-%d %H-'),lpad(ceil((date_format(adate,'%i')+1)/5)*5,2,0)) as xmin, max(high) as high, min(low) as low, sum(total_traded_qty) as ttq, SUBSTRING_INDEX(GROUP_CONCAT(open),',',1) as open,SUBSTRING_INDEX(GROUP_CONCAT(close),',',-1) as close from angel_daily_equity_data_mem where date(adate)='$dt' and angel_symbol in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST' order by 1)  group by angel_symbol, xmin order by angel_symbol, xmin";
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    $cur_s=$result[0]['angel_symbol'];
	    $prev_vol=0;
	    $foundPositive=0;
	    $foundNegative=0;
	    $VolGLow=0;
	    $VolGOpen=0;
	    $VolHHigh=0;
	    $VolHOpen=0;
	    $final=array();
	    foreach($result as $k=>$v){
		if($cur_s != $v['angel_symbol']){
			$final[]=[$cur_s, $VolGLow, $VolGOpen, $VolRHigh, $VolROpen ];
			$prev_vol=0;
			$foundPositive=0;
			$foundNegative=0;
			$VolGLow=0;
			$VolGOpen=0;
			$VolRHigh=0;
			$VolROpen=0;
			$cur_s=$v['angel_symbol'];
		}
		#print_r($v);
		if($v['close'] > $v['open'] && $foundPositive == 0){
			if($prev_vol == 0){
				$prev_vol = $v['ttq'];
			}else{
				if($v['ttq'] > $prev_vol){
					$foundPositive = 1;
					$VolGLow=$v['low'];
					$VolGOpen=$v['open'];
				}
			}
		}else if($v['open'] > $v['close'] && $foundNegative == 0){
			if($prev_vol == 0){
				$prev_vol = $v['ttq'];
			}else{
				if($v['ttq'] > $prev_vol){
					$foundNegative = 1;
					$VolRHigh=$v['high'];
					$VolROpen=$v['open'];
				}
			}
		}
		$prev_vol = $v['ttq'];
		#print "$VolGLow, $VolGOpen, $VolRHigh, $VolROpen, $foundNegative, $foundPositive\n";

	    }
	    $final[]=[$cur_s, $VolGLow, $VolGOpen, $VolROpen, $VolRHigh ];
	    #print_r($final);exit;
	    $service=$this->get_gsheet_handle();
	    $valueRange = new \Google_Service_Sheets_ValueRange();
	    $valueRange->setValues($final);
	    $range="VolumeHits!A3";
	    $options = ['valueInputOption' => 'USER_ENTERED'];
	    $service->spreadsheets_values->update($sheetId, $range, $valueRange, $options);

    }

    function backtest_volume_signal($click, $input)
    {
	    $symbol=$input['symbol'];

	    $sql="select adate as dt from hft_db_data.kt_nse_equities_new where nse_symbol ='RELIANCE' and nse_series='EQ' order by adate desc limit 1";
	    $click_state=$click_db->select($sql); 
	    $tres=$click_state->rows();

    }

    function analyze_volume_data($result)
    {

	    $prev_vol=0;
	    $foundPositive=0;
	    $foundNegative=0;
	    $VolGLow=0;
	    $VolGOpen=0;
	    $VolHHigh=0;
	    $VolHOpen=0;
	    $final=array();
	    foreach($result as $k=>$v){
		#print_r($v);
		if($v['close'] > $v['open'] && $foundPositive == 0){
			if($prev_vol == 0){
				$prev_vol = $v['ttq'];
			}else{
				if($v['ttq'] > $prev_vol){
					$foundPositive = 1;
					$VolGLow=$v['low'];
					$VolGOpen=$v['open'];
				}
			}
		}else if($v['open'] > $v['close'] && $foundNegative == 0){
			if($prev_vol == 0){
				$prev_vol = $v['ttq'];
			}else{
				if($v['ttq'] > $prev_vol){
					$foundNegative = 1;
					$VolRHigh=$v['high'];
					$VolROpen=$v['open'];
				}
			}
		}
		$prev_vol = $v['ttq'];
		#print "$VolGLow, $VolGOpen, $VolRHigh, $VolROpen, $foundNegative, $foundPositive\n";

	    }
	    $final[]=[$cur_s, $VolGLow, $VolGOpen, $VolROpen, $VolRHigh ];
	    return $final;
	    #print_r($final);exit;

    }

    function update_futures_list($click_db)
    {
	    $sheetId="1EU6OqcErJT5kkN4sOJ8qi5YMue0roWkb_kUGXb4v6xE";
	    $spreadsheetId = '18T1xhqbnJ3RNC16N-g84NZ7Y8G6X6ZhaY3fViL4ses8';
	    $end_date = date('Y-m-d', strtotime("-60 days"));

	    $sql="select adate as dt from hft_db_data.kt_nse_equities_new where nse_symbol ='RELIANCE' and nse_series='EQ' order by adate desc limit 1";
	    $click_state=$click_db->select($sql); 
	    $tres=$click_state->rows();
	    $dt=$tres[0]['dt'];

	    $sql="select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST' order by 1";
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    $res=array();
	    foreach($result as $v){
		    $res[]=$v['script_name'];
	    }
	    $scripts="'".implode("','",$res)."'";
	    $dt_array=array();
	    
	    $sql="select nse_symbol,close from hft_db_data.kt_nse_equities_new where adate = '$dt' and nse_symbol in ($scripts) and nse_series='EQ' order by nse_symbol";
	    $click_state=$click_db->select($sql); 
	    $tres=$click_state->rows();
	    foreach($tres as $v){
		    $dt_array[$v['nse_symbol']]['price']=$v['close'];
	    }
	    
	    $sql="select nse_symbol,round(avg(deliverable_qty)) as vol from hft_db_data.kt_nse_equities_new where nse_symbol in ($scripts) and adate > '$end_date' group by nse_symbol";
	    $click_state=$click_db->select($sql); 
	    $tres=$click_state->rows();
	    foreach($tres as $v){
		    $dt_array[$v['nse_symbol']]['delivery_qty']=$v['vol'];
	    }

	    $sql="select nse_symbol,round(avg(total_traded_qty)) as vol,avg(high-low) as atr from hft_db_data.angel_nse_equities_daily where nse_symbol in ($scripts) and adate > '$end_date' group by nse_symbol";
	    #print "$sql\n";
	    $click_state=$click_db->select($sql); 
	    $tres=$click_state->rows();
	    foreach($tres as $v){
		    $atr=$v['atr'];
		    $atr=round(($atr*100)/$dt_array[$v['nse_symbol']]['price']);
		    $dt_array[$v['nse_symbol']]['ttq']=$v['vol'];
		    $dt_array[$v['nse_symbol']]['atr']=$atr;
	    }
	    
	    $final=array();
	    foreach($dt_array as $k=>$v){
		    $final[]=[$k, $v['price'], $v['delivery_qty'], $v['ttq'], $v['atr']];
	    }
	
	    $service=$this->get_gsheet_handle();
	    $valueRange = new \Google_Service_Sheets_ValueRange();
	    $valueRange->setValues($final);
	    $range="FnOStocks!A2";
	    $options = ['valueInputOption' => 'USER_ENTERED'];
	    $service->spreadsheets_values->update($sheetId, $range, $valueRange, $options);
	    $service->spreadsheets_values->update($spreadsheetId, "EOD Data!A2", $valueRange, $options);

    }

    function screen_tick_data_screen($redis,$checkval=3)
    {
	    $data=$redis->hgetall("HFT_AVGVOL_CTR");
	    $msg="";
	    foreach($data as $k=>$v){
		    if($v > $checkval){
			    print "Found : $k - $checkval bars\n";
			    $msg .= "Found : $k - $checkval volume spurt bars\n";
		    }
	    }
	    if($msg){
		    $redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "DB_ALERTS", "msg" => $msg)));
		    system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/broadcast_eod_updates.php >> /tmp/cron_logs & ");
	    }
    }

	function check_index_weekly_levels_abs($click_db, $redis)
	{
		$csql="SELECT nse_symbol, toDate(adate) AS day_date, first_value(open) AS open_price, max(high) AS high_price, min(low) AS low_price, last_value(close) AS close_price FROM hft_db_data.angel_nse_indexes_1min where nse_symbol IN ('NIFTY','BANKNIFTY','SENSEX') GROUP BY nse_symbol, day_date ORDER BY nse_symbol, day_date";
		$click_state=$click_db->select($csql); 
		$tres=$click_state->rows();
		$data = array();
		foreach($tres as $k=>$v){
			$data[$v['nse_symbol']][]=$v;
		}
		$weekly=array();
		$monthy=array();
		$headers=array();
		foreach($data as $k=>$v)
		{
			print "Going for Index: $k\n";
			$headers[]=$k;
			foreach($v as $k1=>$v1){
				$dateTime = new DateTime($v1['day_date']);
				$week=$dateTime->format("o-W");
				$month=$dateTime->format("o-m");
				if(isset($weekly[$week][$k])){
					$weekly[$week][$k]=$weekly[$week][$k]+abs($v1['open_price']-$v1['close_price']);
				}else{
					$weekly[$week][$k]=abs($v1['open_price']-$v1['close_price']);
				}
				if(isset($monthly[$month][$k])){
					$monthly[$month][$k]=$monthly[$month][$k]+abs($v1['open_price']-$v1['close_price']);
				}else{
					$monthly[$month][$k]=abs($v1['open_price']-$v1['close_price']);
				}
			}

		}
		sort($headers);
		ksort($weekly);
		ksort($monthly);
		array_unshift($headers,"");
		$final=array();
		$final1=array();
		$final[]=$headers;
		$final1[]=$headers;
		foreach($weekly as $k=>$v){
			$tdata=array();
			array_push($tdata,$k);
			foreach($headers as $k1=>$v1){
				if(isset($v[$v1])){
					array_push($tdata,$v[$v1]);
				}
			}
			$final[]=$tdata;
		}

		foreach($monthly as $k=>$v){
			$tdata=array();
			array_push($tdata,$k);
			foreach($headers as $k1=>$v1){
				if(isset($v[$v1])){
					array_push($tdata,$v[$v1]);
				}
			}
			$final1[]=$tdata;
		}
		$spreadsheetId = '1EU6OqcErJT5kkN4sOJ8qi5YMue0roWkb_kUGXb4v6xE';
		$options = ['valueInputOption' => 'USER_ENTERED'];
		$service=$this->get_gsheet_handle();
		$valueRange = new \Google_Service_Sheets_ValueRange();
		$range_name="Ranges!AA1";
		$valueRange->setValues($final);
		$service->spreadsheets_values->update($spreadsheetId, $range_name, $valueRange, $options);
		$range_name="Ranges!AN1";
		$valueRange->setValues($final1);
		$service->spreadsheets_values->update($spreadsheetId, $range_name, $valueRange, $options);
	}


	function check_index_weekly_levels($click_db, $redis)
	{
		$csql="SELECT nse_symbol, toDate(adate) AS day_date, first_value(open) AS open_price, max(high) AS high_price, min(low) AS low_price, last_value(close) AS close_price FROM hft_db_data.angel_nse_indexes_1min where nse_symbol IN ('NIFTY','BANKNIFTY','SENSEX') GROUP BY nse_symbol, day_date ORDER BY nse_symbol, day_date";
		$click_state=$click_db->select($csql); 
		$tres=$click_state->rows();
		$data = array();
		foreach($tres as $k=>$v){
			$data[$v['nse_symbol']][]=$v;
		}
		$weekly=array();
		$monthy=array();
		$headers=array();

		foreach($data as $k=>$v)
		{
			print "Going for Index: $k\n";
			$headers[]=$k;
			$headers[]=$k."_ABS";
			foreach($v as $k1=>$v1){
				$dateTime = new DateTime($v1['day_date']);
				$week=$dateTime->format("o-W");
				$month=$dateTime->format("o-m");
				$head_week[]=$week;
				if(isset($weekly[$week][$k])){
					$weekly[$week][$k]=$weekly[$week][$k]+($v1['close_price']-$v1['open_price']);
					$weekly[$week][$k."_ABS"]=$weekly[$week][$k."_ABS"]+abs($v1['high_price']-$v1['low_price']);
				}else{
					$weekly[$week][$k]=($v1['close_price']-$v1['open_price']);
					$weekly[$week][$k."_ABS"]=abs($v1['low_price']-$v1['high_price']);
				}
				if(isset($monthly[$month][$k])){
					$monthly[$month][$k]=$monthly[$month][$k]+($v1['close_price']-$v1['open_price']);
					$monthly[$month][$k."_ABS"]=$monthly[$month][$k."_ABS"]+abs($v1['high_price']-$v1['low_price']);
				}else{
					$monthly[$month][$k]=($v1['close_price']-$v1['open_price']);
					$monthly[$month][$k."_ABS"]=abs($v1['high_price']-$v1['low_price']);
				}
			}

		}
		sort($headers);
		ksort($weekly);
		ksort($monthly);
		array_unshift($headers,"");
		$final=array();
		$final1=array();
		$final[]=$headers;
		$final1[]=$headers;
		foreach($weekly as $k=>$v){
			$tdata=array();
			array_push($tdata,$k);
			foreach($headers as $k1=>$v1){
				if(isset($v[$v1])){
					array_push($tdata,$v[$v1]);
				}
			}
			$final[]=$tdata;
		}

		foreach($monthly as $k=>$v){
			$tdata=array();
			array_push($tdata,$k);
			foreach($headers as $k1=>$v1){
				if(isset($v[$v1])){
					array_push($tdata,$v[$v1]);
				}
			}
			$final1[]=$tdata;
		}
		$spreadsheetId = '1EU6OqcErJT5kkN4sOJ8qi5YMue0roWkb_kUGXb4v6xE';
		$options = ['valueInputOption' => 'USER_ENTERED'];
		$service=$this->get_gsheet_handle();
		$valueRange = new \Google_Service_Sheets_ValueRange();
		$range_name="Ranges!A1";
		$valueRange->setValues($final);
		$service->spreadsheets_values->update($spreadsheetId, $range_name, $valueRange, $options);
		$range_name="Ranges!I1";
		$valueRange->setValues($final1);
		$service->spreadsheets_values->update($spreadsheetId, $range_name, $valueRange, $options);
	}

	function test_iv_calc($click_db, $redis)
	{
		$dt="2025-01-24";
		
		$sql="select *, dateDiff('day',parseDateTimeBestEffort('$dt'), parseDateTimeBestEffort(symbol_expiry)) as edays1 from hft_db_data.angel_nse_iv_data where date(adate)='$dt' and  adate ='$dt 15:29:00' and abs(spot-strike_price) <=325";
		print($sql."\n");

		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$data = array();
		foreach($tres as $k=>$v){
			#$php_iv=shell_exec("php /data/www/custom_websites/hft_bot/tmp_php_scripts/cal_iv.php ".$v['call_ltp']." ".$v['put_ltp']." ".$v['spot']." ".$v['strike_price']." ".$v['edays1']);
			$php_iv=shell_exec("php /data/www/custom_websites/hft_bot/tmp_php_scripts/cal_iv1.php ".$v['call_ltp']." ".$v['put_ltp']." ".$v['spot']." ".$v['strike_price']." ".$v['edays1']);
			$pyt_iv=$this->calculateIVValue($v['spot'], $v['strike_price'], 0.1, $v['edays1'], $v['call_ltp'], $v['put_ltp']);
			$sql="select sum(imp_v)/2 as iv from angel_daily_greeks_data where adate='".$v['adate']."' and UPPER(DATE_FORMAT(STR_TO_DATE(expiry, '%d%b%Y'), '%e %b %Y'))='".$v['symbol_expiry']."' and strike_price='".$v['strike_price']."'";
			$res=$this->db->query($sql);
			$result=$res->result_array();
			$angel_iv=$result[0]['iv'];
			print($v['adate'].",".$v['symbol_expiry'].",".$v['spot'].",".$v['strike_price'].",".$v['call_ltp'].",".$v['put_ltp'].",".$v['edays1'].",".number_format((float)$php_iv, 2, '.', '').",$pyt_iv,$angel_iv\n");
		}

	}


    function screen_tick_data_old(string $stocks_type, object $click_db, object $redis): void
    {
	#sleep(15);
	ini_set('memory_limit', '1G');
	$dt=date("Ymd");
	#$adate=" AND adate <= '2024-05-08 13:06:00' ";
	#$startTime = new DateTime('09:18');
	#$endTime = new DateTime('15:30');
	#$interval = new DateInterval('PT1M');
	#$period = new DatePeriod($startTime, $interval, $endTime);
	#foreach ($period as $time) {
	#	$adate=" AND adate <= '2024-09-27 ".$time->format('H:i:00')."'";
		#}
	$sub_sql="select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST') order by script_name";
	#$sub_sql="'TITAN')";
	#$sub_sql="'SHREECEM')";
	if($stocks_type == "NIFTY50"){
		$sql="select angel_symbol, round(avg(total_traded_qty)) as avg from angel_daily_equity_data_mem where angel_symbol in (select script_name from angel_script_list where exchange='NSE' and script_code like '%-EQ' and script_name in ($sub_sql) $adate group by 1";
	}else{
		$sql="select angel_symbol, round(avg(total_traded_qty)) as avg from angel_daily_equity_data_mem  where angel_symbol not in (select script_name from angel_script_list where exchange='NSE' and script_code like '%-EQ' and script_name in ($sub_sql) $adate  group by 1";
	}
	#print($sql."\n");
        $res=$this->db->query($sql);
	$result=$res->result_array();
	#print_r($result);exit;
	$scripts=array();
	foreach($result as $k=>$v){
		$scripts[$v['angel_symbol']]['avg_volume'] = $v['avg'];
		$avg=$redis->getset("HFT_AVGVOL_".$v['angel_symbol'], $v['avg']);
		$tsql="SELECT open-close as diff from angel_daily_equity_data_mem where angel_symbol='".$v['angel_symbol']."' $adate order by adate desc limit 1";
		#print($tsql."\n");
		$res=$this->db->query($tsql);
		$result=$res->result_array();
		$ct_diff=$result[0]['diff'];
		if(!isset($avg)){
			continue;
		}
		$diff=abs($v['avg']-$avg);
		if($diff == 0){
			continue;
		}
		$chg_pct=($diff*100)/$avg;
		if($chg_pct > 2 && $ct_diff > 0){
			$redis->hincrby("HFT_AVGVOL_CTR_POS",$v['angel_symbol'],1);
			$redis->hset("HFT_AVGVOL_CTR_NEG",$v['angel_symbol'],0);
		}elseif($chg_pct > 2 && $ct_diff < 0){
			$redis->hincrby("HFT_AVGVOL_CTR_NEG",$v['angel_symbol'],1);
			$redis->hset("HFT_AVGVOL_CTR_POS",$v['angel_symbol'],0);
		}else{
			$redis->hset("HFT_AVGVOL_CTR_POS",$v['angel_symbol'],0);
			$redis->hset("HFT_AVGVOL_CTR_NEG",$v['angel_symbol'],0);
		}
		print("$avg, ".$v['avg'].", $diff, $ct_diff, $chg_pct, $adate\n");
	}

	$data=$redis->hgetall("HFT_AVGVOL_CTR_POS");
	#print_r($data);
	$send_alert=false;
	$msg1="";
	foreach($data as $k=>$v){
		if($v>5){
			if(!$msg1){
				$msg1.="Found Positive Volumne for Script :";
			}
			$msg1 .= "\n".$k;
			$send_alert=true;
		}
	}

	$data=$redis->hgetall("HFT_AVGVOL_CTR_NEG");
	#print_r($data);
	$msg2="";
	foreach($data as $k=>$v){
		if($v>5){
			if(!$msg2){
				$msg2.="\n\nFound Negative Volumne for Script :";
			}
			$msg2 .= "\n".$k;
			$send_alert=true;
		}
	}
	$msg=$msg1.$msg2."\n";
	if($send_alert){
		print $msg;
	}
	#}
	#exit;
	#if($send_alert){
	#	$redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "DB_ALERTS", "msg" => $msg)));
	#	system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/broadcast_eod_updates.php >> /tmp/cron_logs & ");
	#}

    }

    function update_gsheet_summary_new($stocks_type, $click_db, $redis)
    {
	sleep(5);
	ini_set('memory_limit', '1G');
	$dt=date("Ymd");
	#while(1){
	$range_name="Tickdata!A1";
	if($stocks_type == "NIFTY50"){
		$sql="select script_token, script_name from angel_script_list where exchange='NSE' and script_code like '%-EQ' and script_name in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST') order by script_name;";
	}else{
		$range_name="Tickdata!J1";
		$m1=strtoupper(date('M'));
		$m2=strtoupper(date('M',strtotime('+1 months')));
		$m3=strtoupper(date('M',strtotime('+2 months')));
		$sql="select script_token, script_code as script_name from angel_script_list where exchange='MCX' and script_type='FUTCOM' and script_name in ('GOLD','SILVER','CRUDEOIL','NATURALGAS','LEAD','NICKEL') and (script_expiry like '%$m1%' or script_expiry like '%$m2%' or script_expiry like '%$m3%') order by script_name;";

	}
        $res=$this->db->query($sql);
	$result=$res->result_array();
	$scripts=array();
	foreach($result as $k=>$v){
		$scripts[$v['script_token']]['script_name'] = $v['script_name'];
	}
	$keys=$redis->keys("HFT_SCPT_DATA_*_".$dt);
	foreach($keys as $k=>$v){
		$det=$redis->hgetall($v);
		$res=explode("_",$v);
		#print_r($det);
		if($scripts[$res[3]]){
			$scripts[$res[3]]['prev_avg']=$det['prev_avg'];
			$scripts[$res[3]]['prev_monf']=$det['prev_monf'];
			$scripts[$res[3]]['total_qty']=$det['total_qty'];
		}
	}
	$final=array();
        $row_header=["Script","Average","NetMoneyFlow","TodayVolume"];
	$final[]=array("Last Updated",date("Y-m-d H:i:s"));
	$final[]=$row_header;
	foreach($scripts as $k=>$v){
		$final[] = [$v['script_name'], $v['prev_avg'], $v['prev_monf'], $v['total_qty']];
	}
	#print_r($scripts);exit;
	$spreadsheetId = '18T1xhqbnJ3RNC16N-g84NZ7Y8G6X6ZhaY3fViL4ses8';
	$service=$this->get_gsheet_handle();
	$valueRange = new \Google_Service_Sheets_ValueRange();
	$valueRange->setValues($final);
	$options = ['valueInputOption' => 'USER_ENTERED'];
	$service->spreadsheets_values->update($spreadsheetId, $range_name, $valueRange, $options);
	#sleep(15);
	#}
    }

    function update_gsheet_summary($stocks_type, $sim_type="moneyflow", $click_db, $redis)
    {
	ini_set('memory_limit', '1G');
	#sleep(10);
	$strategy_data=array('strategy_id' => 5,"strategy_type" => "VALIDATE");
	$dt=$redis->hget("HFT_IV_VALUES","CURR_DT");
	$spreadsheetId = '18T1xhqbnJ3RNC16N-g84NZ7Y8G6X6ZhaY3fViL4ses8';
	$range=$stocks_type."_S!A1";
	if($stocks_type == "NIFTY50"){
        	$sql="select adate,angel_symbol,open,high,low,close,total_traded_qty,angel_script_code from angel_daily_equity_data_mem where adate >= '$dt 00:00:00' and adate < date_add('$dt 00:00:00', INTERVAL 1 day)  and angel_symbol in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST' order by 1) order by angel_symbol,adate";
        }elseif(in_array($stocks_type, array("FUTIDX","FUTSTK","OPTIDX","OPTSTK"))){
                $sql="select adate,angel_symbol,open,high,low,close,total_traded_qty,angel_script_code from angel_daily_equity_data_mem where adate >= '$dt 00:00:00' and adate < date_add('$dt 00:00:00', INTERVAL 1 day) and angel_script_code in (select script_token from angel_script_list where exchange='NFO' and script_type='$stocks_type')  order by angel_symbol,adate";
        }else{
        	$sql="select adate,angel_symbol,open,high,low,close,total_traded_qty,angel_script_code from angel_daily_equity_data_mem where adate >= '$dt 00:00:00' and adate < date_add('$dt 00:00:00', INTERVAL 1 day) and angel_symbol not in (select distinct(script_name) from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_name not like '%1NSETEST' order by 1) and angel_script_code not in (select script_token from angel_script_list where exchange='NFO')  order by angel_symbol,adate";
	}
	print($sql)." ".date("Y-m-d H:i:s")."\n";
        $res=$this->db->query($sql);
	$result=$res->result_array();
	print "Got The Data ".date("Y-m-d H:i:s")."\n";
	if($sim_type != "moneyflow"){
		$final=array();
		$final[]=array("Last Updated",date("Y-m-d H:i:s"));
		$row_header=["Script","Ltp","LowerBand1","LowerBand2","HigherBand1","HigherBand2"];
		$range=$stocks_type."_sqr!A1";
		$final[]=$row_header;
		$bars=array();
		for($i=1;$i<=399;$i=$i+2){
			$bars[$i]=$i*$i;
		}
		$cur_s=$result[0]['angel_symbol'];
		$prev_close=0;
		foreach($result as $k=>$v){
			if($cur_s != $v['angel_symbol']){
				$nr=floor(sqrt($prev_close));
				$ub=$lb=0;
				if($nr%2 == 0){
					$lb=$nr-1;
					$ub=$nr+1;
				}else{
					$lb=$nr;
					$ub=$nr+2;
				}
				$ubn=$bars[$ub];
				$lbn=$bars[$lb];
				$pcrt=round($prev_close/200);
				if(($prev_close-$lbn) <= $pcrt || ($ubn-$prev_close) <= $pcrt){
					$final[] = [$cur_s, $prev_close,$bars[$lb-2],$bars[$lb],$bars[$ub],$bars[$ub+2]];
					$strategy_data['stocks'][]=array('code' => $result[$k-1]['angel_script_code'],'exchange' => 'NSE','stock_name' => $cur_s,'order_type' => 'LONG');
				}
				$cur_s=$v['angel_symbol'];
			}
			$prev_close=$v['close'];
		}
		#print_r($final);exit;
		$strategy_json=json_encode($strategy_data);
		$redis->rpush("HFT_STRATEGY_P2",$strategy_json);
		$service=$this->get_gsheet_handle();
		$valueRange = new \Google_Service_Sheets_ValueRange();
		$valueRange->setValues($final);
		$options = ['valueInputOption' => 'USER_ENTERED'];
		$service->spreadsheets_values->update($spreadsheetId, $range, $valueRange, $options);
		
	}else{
	#print_r($result);exit;
	$final=array();
	$final_ad=array();
        $row_header=["Script","Average","NetMoneyFlow","PN Minutes","TodayVolume","Details","ATR","Vol Pct Change","AvgDeliveryVol","60DayAvgVol","Pct Change"];
	$final[]=array("Last Updated",date("Y-m-d H:i:s"));
	$final[]=$row_header;
	$final_ad[]=["DateTime","Positive","Negative"];

	$mf_tracker=0;
	$prev_avg=0;
	$prev_monflow=0;
	$prev_mon=0;
	$tot_qty=0;
	$cur_s=$result[0]['angel_symbol'];
	$dt_array=array();
	foreach($result as $k=>$v){
		#print_r($v);
		if($cur_s != $v['angel_symbol']){
			$avg_volumne=0;
			$atr=0;
        		if(!in_array($stocks_type, array("FUTIDX","FUTSTK","OPTIDX","OPTSTK"))){
				$det_link='=HYPERLINK("https://stocks.issosolutions.com/angel/show_details?stock='.$cur_s.'","Show Details")';
				$final[] = [$cur_s, $avg, $prev_monflow,$mf_tracker,$tot_qty,$det_link];
			}else{
				$final[] = [$cur_s, $avg, $prev_monflow,$mf_tracker,$tot_qty];
			}
			$mf_tracker=0;
			$prev_avg=0;
			$prev_monflow=0;
			$prev_mon=0;
			$tot_qty=0;
			$cur_s=$v['angel_symbol'];
			#print($result[0]['angel_symbol']);
			#exit;

		}
		$avg=round(($v['high']+$v['low'])/2);
		$money=round(($avg*$v['total_traded_qty'])/1000);
		$tot_qty=$tot_qty+$v['total_traded_qty'];
		$result[$k]['avg']=$avg;
		$result[$k]['money']=$money;
		if($prev_avg == 0){
			if($v['close'] < $v['open']){
				$mon_multi=$result[$k]['money']*-1;
			}else{
				$mon_multi=$result[$k]['money'];
			}
		}elseif($prev_avg != $avg){
			if($prev_avg > $avg){
				$mon_multi=$result[$k]['money']*-1;
			}else{
				$mon_multi=$result[$k]['money']*1;
			}
		}else{
			if($prev_mon < 0){
				$mon_multi=$result[$k]['money']*-1;
			}else{
				$mon_multi=$result[$k]['money']*1;
			}
		}
		$result[$k]['moneyf']=$prev_monflow+$mon_multi;
		$prev_avg=$avg;
		$prev_mon=$mon_multi;
		$prev_monflow=$result[$k]['moneyf'];
		if($prev_monflow < 0){
			if($mf_tracker < 0 || $mf_tracker == 0){
				$mf_tracker--;
			}else{
				$mf_tracker=-1;
			}
			if(isset($dt_array[$v['adate']]['decline'])){
				$dt_array[$v['adate']]['decline']++;
			}else{
				$dt_array[$v['adate']]['decline']=1;
			}
		}else{
			if($mf_tracker > 0 || $mf_tracker == 0){
				$mf_tracker++;
			}else{
				$mf_tracker=1;
			}
			if(isset($dt_array[$v['adate']]['advance'])){
				$dt_array[$v['adate']]['advance']++;
			}else{
				$dt_array[$v['adate']]['advance']=1;
			}
		}
		#print $prev_monflow.",".$prev_avg."\n";

	}
	$det_link='=HYPERLINK("https://stocks.issosolutions.com/angel/show_details?stock='.$cur_s.'","Show Details")';
	$final[] = [$cur_s, $avg, $prev_monflow,$mf_tracker, $tot_qty, $det_link];
	krsort($dt_array);
	foreach($dt_array as $k=>$v){
		$final_ad[]=[$k,$v['advance'],$v['decline']];
	}
	#print_r($final);exit;
	$service=$this->get_gsheet_handle();
	$valueRange = new \Google_Service_Sheets_ValueRange();
	$valueRange->setValues($final);
	$valueRange1 = new \Google_Service_Sheets_ValueRange();
	$valueRange1->setValues($final_ad);
	$options = ['valueInputOption' => 'USER_ENTERED'];
	$service->spreadsheets_values->update($spreadsheetId, $range, $valueRange, $options);
	$range=$stocks_type."_S!M2";
	$service->spreadsheets_values->update($spreadsheetId, $range, $valueRange1, $options);
	}
    }

    function update_gsheet_money_flow_tick($stock, $sheet_name)
    {
	$dt=date('Y-m-d');
	$sql="select adate,unix_timestamp(adate) as adate1,angel_symbol,last_traded_price,last_traded_quantity,average_traded_price, volume_trade_for_the_day, sequence_number, open_price_of_the_day, high_price_of_the_day, low_price_of_the_day, closed_price  from angel_daily_tick_data where angel_symbol='$stock-EQ' and date(adate)='$dt'";
	$spreadsheetId = '18T1xhqbnJ3RNC16N-g84NZ7Y8G6X6ZhaY3fViL4ses8';
	$range=$sheet_name."!A2";
        $res=$this->db->query($sql);
	$result=$res->result_array();
	$final=array();
	$final_one=array();
	$today_timestamp=strtotime(date('Y-m-d 9:15:0'))*1000;
	#$today_timestamp=strtotime(date('Y-m-9 9:15:0'));
	$prev_avg=0;
	$tot_qty=0;
	$prev_monf=0;

	foreach($result as $k=>$v){
		#$final[]=array_values($result[$k]);
		#print $v['adate1']."  => ".$today_timestamp."\n";
		if($v['adate1'] < $today_timestamp){
		#	print "skipping value\n";
			continue;
		}
		if($tot_qty == $v['volume_trade_for_the_day']){
                        continue;
                }else{
                        $trade_qty=$v['volume_trade_for_the_day']-$tot_qty;
		}
		$avg=$v['average_traded_price']/100;
		$money=round(($avg*$trade_qty)/1000);
		$tot_qty=$v['volume_trade_for_the_day'];
		if($prev_avg == 0){
                        if($v['closed_price'] < $v['open_price_of_the_day']){
                                $mon_multi=$money*-1;
                        }else{
                                $mon_multi=$money;
                        }
                }elseif($prev_avg != $avg){
                        if($prev_avg > $avg){
                                $mon_multi=$money*-1;
                        }else{
                                $mon_multi=$money;
                        }
                }else{
                        if($prev_monf < 0){
                                $mon_multi=$money*-1;
                        }else{
                                $mon_multi=$money;
                        }
		}
		$moneyf=$prev_monf+$mon_multi;
		$prev_avg=$avg;
                $prev_monf=$moneyf;
		#$final_one[] = array('timestamp' => $v['adate'],'volume' => $trade_qty, 'prev_monf' => $moneyf, 'prev_avg' => $avg, 'total_qty' => $tot_qty);
		$final_one[] = array('timestamp' => $v['adate'],'script' => $stock,'ltp' => ($v['last_traded_price']/100), 'atp' => ($v['average_traded_price']/100), 'volume' => $v['volume_trade_for_the_day'], 'total_qty' => $trade_qty, 'prev_monf' =>  $mon_multi, 'tot_moneyf' => $prev_monf);
	}
	#print_r($final_one);exit;
	foreach($final_one as $v){
		$dt=date("Y-m-d H:i:0",strtotime($v['timestamp']));
		if(isset($final[$dt])){
			$final[$dt]['volume']=$v['volume'];
			$final[$dt]['prev_monf']=$final[$dt]['prev_monf']+$v['prev_monf'];
			$final[$dt]['tot_moneyf']=$final[$dt]['tot_moneyf']+$v['tot_moneyf'];
			$final[$dt]['total_qty']=$final[$dt]['total_qty']+$v['total_qty'];
		}else{
			$final[$dt]=$v;
		}
	}
        $row_header=["Date","Script","ATP","Volume","VDiff","MoneyF","Total MF"];
	$final1=array();
	foreach($final as $v){
		//if($v['timestamp']){
		$final1[] = [$v['timestamp'], $v['script'], $v['atp'],  $v['volume'],$v['total_qty'],$v['prev_monf'], $v['tot_moneyf']];
		//}
	}
	$final1[]=$row_header;
	krsort($final1);
	$final1 = array_values($final1);
	#print_r($final1);exit;
	 
	$service=$this->get_gsheet_handle();
	$valueRange = new \Google_Service_Sheets_ValueRange();
	$valueRange->setValues($final1);
	$options = ['valueInputOption' => 'USER_ENTERED'];
	$service->spreadsheets_values->update($spreadsheetId, $range, $valueRange, $options);
    }

    function update_gsheet_money_flow_cash($redis, $stock, $sheet_name)
    {
        $row_header=["Date","Script","Volumne","Average","MoneyFlow","NetMoneyFlow"];
        #$row_header=["Date","Script","Open","High","Low","Close","Volumne","Average","MoneyFlow","NetMoneyFlow"];

	$dt=$redis->hget("HFT_IV_VALUES","CURR_DT");

	$spreadsheetId = '18T1xhqbnJ3RNC16N-g84NZ7Y8G6X6ZhaY3fViL4ses8';
	$range=$sheet_name."!A2";
	#print($range);
        $sql="select adate,angel_symbol,open,high,low,close,total_traded_qty from angel_daily_equity_data_mem where date(adate)='$dt' and angel_symbol='$stock' order by adate asc";
        $res=$this->db->query($sql);
	$result=$res->result_array();
	$final=array();
	#$final[]=$row_header;
	$prev_avg=0;
	$prev_monflow=0;
	$prev_mon=0;
	foreach($result as $k=>$v){
		$avg=round(($v['high']+$v['low'])/2);
		$money=round(($avg*$v['total_traded_qty'])/1000);
		$result[$k]['avg']=$avg;
		$result[$k]['money']=$money;
		$mon_multi=1;
		if($prev_avg == 0){
			if($v['close'] < $v['open']){
				$mon_multi=$result[$k]['money']*-1;
			}else{
				$mon_multi=$result[$k]['money'];
			}
		}elseif($prev_avg != $avg){
			if($prev_avg > $avg){
				$mon_multi=$result[$k]['money']*-1;
			}else{
				$mon_multi=$result[$k]['money']*1;
			}
		}else{
			if($prev_mon < 0){
				$mon_multi=$result[$k]['money']*-1;
			}else{
				$mon_multi=$result[$k]['money']*1;
			}
		}
		#print($prev_avg.",".$avg.",".$mon_multi."\n");
		$result[$k]['money_old']=$mon_multi;
		$prev_mon=$mon_multi;
		$result[$k]['moneyf']=$prev_monflow+$mon_multi;
		unset($result[$k]['money']);
		unset($result[$k]['open']);
		unset($result[$k]['high']);
		unset($result[$k]['low']);
		unset($result[$k]['close']);
		$final[]=array_values($result[$k]);
		$prev_avg=$avg;
		$prev_monflow=$result[$k]['moneyf'];
		#print_r($result[$k]);exit;

	}
	$final[]=$row_header;
	krsort($final);
	$final1 = array_values($final);
	#print_r($final);exit;
	if($sheet_name){
		$service=$this->get_gsheet_handle();
		$valueRange = new \Google_Service_Sheets_ValueRange();
		$valueRange->setValues($final1);
		$options = ['valueInputOption' => 'USER_ENTERED'];
		$service->spreadsheets_values->update($spreadsheetId, $range, $valueRange, $options);
	}else{
		return $final;
	}
	
    }

    function generate_totp()
    {
	    $secret_key = 'KKNMKJCK35GSRHZRMCNXWLJPO4';
	    $totp = new TOTP('test',$secret_key,30,'sha1',6);
	    #$totp->setSecret($secret_key);
	    $token = $totp->now();
	    echo 'Generated TOTP token: ' . $token;
    }

    function all_acc_functions($redis, $func_type)
    {
	    $sql="SELECT * FROM hft_trading_account_master where account_active=1";
	    print($sql);
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    foreach($result as $k=>$v){
		    $input=array();
		    if($func_type == "logout"){
			    $input['action'] = "ANGEL_LOGOUT";
			    $input['acc_name'] = $v['name'];
		    }elseif($func_type == "login"){
			    $input['action'] = "ANGEL_LOGIN";
			    $input['acc_name'] = $v['name'];
		    }else{
			    print "No Action Defined.\n";
		    }
		    $json=json_encode($input);
		    if($json){
			    $redis->rpush("HFTP_P1_JOB_QUEUE",$json);
		    }
	    }
    }

    function check_all_accounts($redis)
    {
	    $list_value="FETCH_STOCK_DATA|||NSE|||1885|||ONE_MINUTE|||2024-03-15 09:15|||2024-03-15 09:30|||111111";
	    $job_values=explode("|||",$list_value);
	    $sql="SELECT * FROM hft_trading_account_master where account_active=1";
	    #print($sql);
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    foreach($result as $k=>$v){
		    $data=$this->fetch_stock_data($redis,$job_values,$v['name']);
		    #print_r($data);
		    if($data['data']){
			    print ("ACC : ".$v['name']." => Status :".$data['status']." Count:".count($data['data'])."\n");
		    }else{
			    print ("ACC : ".$v['name']." => Status :".$data['status']." Count: 0\n");
		    }
	    }
    }

    function update_strategy_ltp_rates()
    {
	    $sql="select distinct(script_code) as code,nse_symbol,ltp,entry_price from strategy_trade_log where trade_status=0";
	    print($sql);
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    foreach($result as $k=>$v){
			$sql="select close from angel_daily_equity_data_mem where angel_script_code=".$v['code']." order by adate desc limit 1";
			print("\n".$sql);
			$res=$this->db->query($sql);
			$result=$res->result_array();
			if($result){
				$ltp = $result[0]['close'];
				$sql="UPDATE strategy_trade_log set ltp=$ltp where script_code=".$v['code']." AND trade_status=0";
				$res=$this->db->query($sql);
			}
	    }

	    $sql="select id, script_code,nse_symbol,ltp,entry_price, if(stop_loss >= ltp,'SL',if(profit_book > ltp,'PB','NA')) as action from strategy_trade_log where trade_status=0 AND entry_type='LONG' AND (stop_loss >= ltp OR profit_book > ltp) UNION select id, script_code,nse_symbol,ltp,entry_price, if(stop_loss <= ltp,'SL',if(profit_book < ltp,'PB','NA')) as action from strategy_trade_log where trade_status=0 AND entry_type='SHORT' AND (stop_loss <= ltp OR profit_book < ltp)";
	    $res=$this->db->query($sql);
	    $result=$res->result_array();
	    foreach($result as $k=>$v){
		    if($v['action'] == 'SL'){
			    $sql="UPDATE strategy_trade_log set trade_exit_date=NOW(), exit_price=ltp,trade_status=1,comment='SL Hit' where id=".$v['id']; 
			    $res=$this->db->query($sql);
		    }elseif($v['action'] == 'PB'){
			    $sql="UPDATE strategy_trade_log set trade_exit_date=NOW(), exit_price=ltp,trade_status=1,comment='Profit Booked' where id=".$v['id']; 
			    $res=$this->db->query($sql);
		    }
	    }
    }

    function clean_db_sheet()
    {
	    $spreadsheetId = $this->config->config['GSheets']['db'];
	    $range = 'StockTracker!A3:E600';

	    $service=$this->get_gsheet_handle();
	    $response = $service->spreadsheets_values->get($spreadsheetId, $range);
	    $values = $response->getValues();
	    $script=array();
	    $script[]=array("Last Updated",date("Y-m-d H:i:s"));
	    $script[]=array("TargetHit","LTP","PctChange");
	    foreach($values as $v){
                if($v[0] != ""){
                        $script[] = [0,0,0];
		}
	    }

            $valueRange = new \Google_Service_Sheets_ValueRange();
            $valueRange->setValues($script);
            $range = 'StockTracker!F1'; // here we use the name of the Sheet to get all the rows
            $options = ['valueInputOption' => 'USER_ENTERED'];
            $service->spreadsheets_values->update($spreadsheetId, $range, $valueRange, $options);
    }

    function update_db_sheet($redis,$type,$click_db)
    {
	    $spreadsheetId = $this->config->config['GSheets']['db'];
	    $range = 'StockTracker!A3:F600';
	    $strategy_data=array('strategy_id' => 4,"strategy_type" => "VALIDATE");

	    $service=$this->get_gsheet_handle();
	    $response = $service->spreadsheets_values->get($spreadsheetId, $range);
	    $values = $response->getValues();
	    $script=array();
	    $script[]=array("Last Updated",date("Y-m-d H:i:s"));
	    $script[]=array("TargetHit","LTP","PctChange");
	    $secs=ceil((count($values)/3))+2;
	    $secs=10;
	    $res=array();
	    foreach($values as $v){
		    $res[]=$v[0];
	    }
	    $chunks=array_chunk($res, 50);
	    foreach($chunks as $chunk){
		$jobdata=array("action" => "FETCH_LTP_DATA", "mode" => "FULL", "exchangeTokens" => array("NSE" => $chunk), "return_params" => array("action" => "process_ltp_data"));
                $redis->rpush("HFTP_P1_JOB_QUEUE", json_encode($jobdata));
	    }

	    print "Sleeping for $secs\n";
	    sleep($secs);
	    $alerts=0;
			
	    foreach($values as $v){
                if($v[0] != ""){
                        $sql="select ltp, pctchange from angel_nse_ltp_data where angel_script_code=".$v[0]." limit 1";
                        $res=$this->db->query($sql);
                        $result=$res->result_array();
                        if($result){
                                $ltp = $result[0]['ltp'];
                                $pct_change = $result[0]['pctchange'];
			}
			if($v[5] == 1){
				$script[] = [1,$ltp,$pct_change];
			}else{
				$target=$v[3];
				$percentage=$v[4];
				$difference = ($pct_change*100)/$target;
				#print "$pct_change, $target, $percentage, $difference\n";
				if($difference > $percentage){
					$redis->rpush("HFT_TGRAM_ALERTS",json_encode(array("action" => "DB_ALERTS", "msg" => "Script Hit : ".$v[2]." => ".$pct_change)));
					$thit=1;
					$alerts=1;
				}else{
					$thit=0;
				}
				$script[] = [$thit,$ltp,$pct_change];
			}
                }
	    }
		if($alerts){
	    system("nohup php /data/www/custom_websites/hft_bot/cron_scripts/broadcast_eod_updates.php >> /tmp/cron_logs & ");
		}
	    $strategy_json=json_encode($strategy_data);
            #$redis->rpush("HFT_STRATEGY_P2",$strategy_json);

            $valueRange = new \Google_Service_Sheets_ValueRange();
            $valueRange->setValues($script);
            $range = 'StockTracker!F1'; // here we use the name of the Sheet to get all the rows
            $options = ['valueInputOption' => 'USER_ENTERED'];
            $service->spreadsheets_values->update($spreadsheetId, $range, $valueRange, $options);

    }

    function update_rohan_sheet($redis,$type,$click_db)
    {
	    $spreadsheetId = '1CTSnpNPzKJiH_f2cXUH2Ls0hZYTYjMiABclQsunrXLY';
	    $range = 'PorfolioTracker!A3:C300'; // here we use the name of the Sheet to get all the rows
	    $strategy_data=array('strategy_id' => 4,"strategy_type" => "VALIDATE");

	    $service=$this->get_gsheet_handle();
	    $response = $service->spreadsheets_values->get($spreadsheetId, $range);
	    $values = $response->getValues();
	    $script=array();
	    $script[]=array("Last Updated",date("Y-m-d H:i:s"));
	    $script[]=array("PrevClose","LTP","Change");
	    $secs=ceil((count($values)/3))+2;
	    $dt=date("Y-m-d");
	    $db="mysql";
	    $table_name="angel_daily_equity_data_mem";
	    foreach($values as $v){
			$strategy_data['stocks'][]=array('code' => $v[0],'exchange' => $v[1],'stock_name' => $v[2],'order_type' => 'LONG');

                #$str="FETCH_ANGEL_DATA_1MIN_CLICK|||".$v[1]."|||".$v[0]."|||ONE_MINUTE|||".$dt." 09:00|||".$dt." 15:30|||".$v[2]."|||".$db."|||".$table_name;
                #$str="FETCH_STOCK_DATA_GENERIC|||".$v[1]."|||".$v[0]."|||ONE_MINUTE|||".$dt." 09:00|||".$dt." 15:30|||".$v[2]."|||".$db."|||".$table_name;
				$j=array("action" => "fetch_angel_data", "exchange" => $v[1], "symboltoken" => $v[0], "scr_code" => $v[2], "interval" => "ONE_MINUTE", "fromdate" => $dt." 09:00", "todate" => $dt." 15:30", "return_params" => array("symboltoken" => $v[1], "scr_code" => $v[2], "action" => "process_data_jobs", "target_tablename" => "angel_daily_equity_data_mem"));
				
				$json=json_encode($j);
				$redis->rpush("HFTP_P1_JOB_QUEUE", $json);

    
			#$redis->rpush("HFT_JOB_QUEUE_P1", $str);
	    }
	    print "Sleeping for $secs\n";
	    sleep($secs);
	    foreach($values as $v){
		if($v[0] != ""){
			$csql="select close from hft_db_data.angel_nse_equities_daily where symbol_code='".$v[0]."' order by adate desc limit 1;";
			#$click_state=$click_db->select($csql); 
			#$tres=$click_state->rows();
			#$ltp=$pclose=0;
			#if($tres[0]['close']){
			#	$pclose=$tres[0]['close'];
			#}
			$pclose=0;
			if($v[0] != "#N/A"){
			$sql="select close from angel_daily_equity_data_mem where angel_script_code=".$v[0]." order by adate desc limit 1";
			$res=$this->db->query($sql);
			$result=$res->result_array();
			if($result){
				$ltp = $result[0]['close'];
			}
			$script[] = [$pclose,$ltp];
			}else{
			$script[] = [$pclose,0];

			}
		}
	    }
	    $strategy_json=json_encode($strategy_data);
	    $redis->rpush("HFT_STRATEGY_P2",$strategy_json);

	    $valueRange = new \Google_Service_Sheets_ValueRange();
	    $valueRange->setValues($script);
	    $range = 'PorfolioTracker!D1'; // here we use the name of the Sheet to get all the rows
	    $options = ['valueInputOption' => 'USER_ENTERED'];
	    $service->spreadsheets_values->update($spreadsheetId, $range, $valueRange, $options);
    }

    function update_rohan_sheet_master($redis,$type)
    {
	print_r(array_keys($this->config->config['GSheets']));

	if($type == "NSE"){
		$range="StockMaster!A2";
		$sql="select script_token,script_code,script_name from angel_script_list where script_type='' and exchange='NSE' and (script_code like '%-EQ' or script_code like '%-BE' ) order by script_name";
	}elseif($type == "FUTSTK"){
		$range="FutStkMaster!A2";
		$exp=$this->get_current_expiry();
		$sql="select script_name,script_expiry,script_lotsize  from angel_script_list where exchange='NFO' and script_type='FUTSTK' and script_expiry='$exp' order by script_name;";
	}else{
		$range="BseList!A2";
		$sql="select script_token,script_code,script_name from angel_script_list where script_type='' and exchange='BSE' and script_lotsize=1 order by script_name";
	}
        $res=$this->db->query($sql);
	$result=$res->result_array();
	$final=array();
	foreach($result as $k=>$v){
		$final[]=array_values($result[$k]);
	}
	$service=$this->get_gsheet_handle();
	$valueRange = new \Google_Service_Sheets_ValueRange();
	$valueRange->setValues($final);
	$options = ['valueInputOption' => 'USER_ENTERED'];
	if($type == "FUTSTK"){
			$service->spreadsheets_values->update($this->config->config['GSheets']['kt'], $range, $valueRange, $options);
	}else{
		foreach(array_keys($this->config->config['GSheets']) as $k=>$v){
			$service->spreadsheets_values->update($this->config->config['GSheets'][$v], $range, $valueRange, $options);
		}
	}
    }

    function get_current_expiry()
    {
	    $sql="select script_expiry from angel_script_list where script_name='RELIANCE' and script_type ='FUTSTK' order by script_token asc limit 1";
	    $res=$this->db->query($sql);
	    if($res){
	    	$result=$res->result_array();
		return $result[0]['script_expiry'];
	    }
    }

	function update_vimalbhai_data($redis)
	{
		$base_url="https://mapi.indiamart.com/wservce/crm/crmListing/v2/?glusr_crm_key=mR27FbFl5XbATvep432M7l6Kp1bCmDI=&";
		$start_date=date("Y-m-d");
		$i = new DateTime($start_date);
		$i->modify('-1 day');
		while(1){
			$end_time=$i->format("d-M-Y");
			$i->modify('-6 day');
			$start_time=$i->format("d-M-Y");
			$i->modify('-1 day');
			print " Goind for $start_time => $end_time\n";
			#$url="https://delrique.issosolutions.com/data.csv";
			$url=$base_url."start_time=".$start_time."&end_time=".$end_time;
			#print($url);exit;
			$result=$this->get_normal_curl_output($url);
			if($result['CODE'] == 200 and $result['TOTAL_RECORDS'] > 0){
				print "Found records for this Date : ".$result['TOTAL_RECORDS']."\n";
				foreach($result['RESPONSE'] as $k=>$v){
					$sql="INSERT INTO kt_vimabbhai_crm values(NULL,'".urlencode($v['UNIQUE_QUERY_ID'])."','".urlencode($v['QUERY_TYPE'])."','".urlencode($v['QUERY_TIME'])."','".urlencode($v['SENDER_NAME'])."','".urlencode($v['SENDER_MOBILE'])."','".urlencode($v['SENDER_EMAIL'])."','".urlencode($v['SUBJECT'])."','".urlencode($v['SENDER_COMPANY'])."','".urlencode($v['SENDER_ADDRESS'])."','".urlencode($v['SENDER_CITY'])."','".urlencode($v['SENDER_STATE'])."','".urlencode($v['SENDER_PINCODE'])."','".urlencode($v['SENDER_COUNTRY_ISO'])."','".urlencode($v['SENDER_MOBILE_ALT'])."','".urlencode($v['SENDER_PHONE'])."','".urlencode($v['SENDER_PHONE_ALT'])."','".urlencode($v['SENDER_EMAIL_ALT'])."','".urlencode($v['QUERY_PRODUCT_NAME'])."','".urlencode($v['QUERY_MESSAGE'])."','".urlencode($v['QUERY_MCAT_NAME'])."','".urlencode($v['CALL_DURATION'])."','".urlencode($v['RECEIVER_MOBILE'])."',NOW())";
					$res=$this->db->query($sql);
				}
			}else{
				print "Invalid Response\n";
				print json_encode($result);
			}
			sleep(302);
		}
	}

    function get_gsheet_handle()
    {
		include_once("application/third_party/google_api/vendor/autoload.php");
		$path = '/data/www/custom_websites/hft_bot/application/third_party/google_api/gsheet_credentials.json';
		// configure the Google Client
		$client = new \Google_Client();
		$client->setApplicationName('Google Sheets API');
		$client->setScopes([\Google_Service_Sheets::SPREADSHEETS]);
		$client->setAccessType('offline');
		$client->setAuthConfig($path);
		$service = new \Google_Service_Sheets($client);
		return $service;
    }

    function push_to_gsheet($result, $spreadsheetId, $range)
    {
		$final=array();
		foreach($result as $k=>$v){
			$final[]=array_values($result[$k]);
		}
		#print_r($final);exit;
		$service=$this->get_gsheet_handle();
		$valueRange = new \Google_Service_Sheets_ValueRange();
		$valueRange->setValues($final);
		$options = ['valueInputOption' => 'USER_ENTERED'];
		$service->spreadsheets_values->update($spreadsheetId, $range, $valueRange, $options);
    }

	function processTelegramSignals($redis,$data,$click_db)
	{
		#print_r($data);
		$strategy_data=array('strategy_id' => $data['strategy_id'],"strategy_type" => "VALIDATE");
		if(strtoupper($data['stock_type']) == "CASH"){
			$sql="select * from angel_script_list where script_code = '".$data['symbol']."-EQ'";
		}else{
			$dt=strtotime($data['day']."-".$data['month']."-".$data['year']);
			$fno_exp = strtoupper($data['symbol'].date('dMy', $dt).$data['strike'].$data['option_type']);
			$sql="select * from angel_script_list where script_name = '".$data['symbol']."' AND script_code='".$fno_exp."'";
		}
		print("\n First : $sql");
		$res=$this->db->query($sql);
		if($res){
			$result=$res->result_array();
			$strategy_data['stocks'][]=array('code' => $result[0]['script_token'], 'strategy_type' => 'VALIDATE','exchange' => 'NSE','stock_name' => $result[0]['script_name'],'order_type' => 'LONG');
			
			$sql="select * from strategy_master a left join strategy_trading_mapping b on a.id=b.strategy_id left join hft_trading_details c on b.trading_id=c.id where a.id=".$data['strategy_id'];
			print("\n Second : $sql");
			$res=$this->db->query($sql);
			$tres=$res->result_array();
			$trade_parameters = json_decode($tres[0]['trade_parameters'], true);
			print_r($trade_parameters);
			$trade_acc_id = $trade_parameters['details'][0]['acc_id'];

			$sql="select * from hft_trading_account_master where id=".$trade_acc_id;
			print("\n Third : $sql");
			$res=$this->db->query($sql);
			$tres=$res->result_array();
			if($tres){
				$acc_id=$tres[0]['name'];
				$lots=$result[0]['script_lotsize']*$data['lots'];
				$cmd_str="$acc_id|||NORMAL|||".$result[0]['script_name']."|||".$result[0]['script_token']."|||".$data['stock_action']."|||".$result[0]['exchange']."|||MARKET|||CARRYFORWARD|||DAY|||0|||0|||0|||".$lots."|||XXXXXX";
				#$redis->rpush("HFT_PROCESS_ORDERS",$cmd_str);
			}
		}
		$strategy_json=json_encode($strategy_data);
		$redis->rpush("HFT_STRATEGY_P1",$strategy_json);
	}

	function setParamsToRedisForIV($click_db, $redis)
	{
		$script="NIFTY";

		$sql="select date(adate) as dt,count(1) from hft_db_data.angel_nse_indexes_1min group by 1 order by 1 desc limit 2";
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$prev_dt=$tres[1]['dt'];
		$current_dt=$tres[0]['dt'];

		if($current_dt != date("Y-m-d")){
			$prev_dt = $current_dt;
			$current_dt = date("Y-m-d");
		}

		$sql="select distinct(script_name),script_expiry,DATE_FORMAT(STR_TO_DATE(script_expiry, '%d%b%Y'),'%Y-%m-%d') as dt from angel_script_list where exchange IN('NFO','BFO') and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$current_dt') >=0 and script_type='OPTIDX' and script_name='$script' order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 10";
		print($sql."\n");
		$res=$this->db->query($sql);
		$expiries=$res->result_array();
		$exp=array();
		#print_r($expiries);exit;
		foreach($expiries as $k=>$v){
			$exp[$v['dt']]=$v['script_expiry'];
		}
		#unset($exp['2025-01-16']);
		$final_exp=$this->getExpiriesForToday(array_keys($exp));
		#print_r($final_exp);exit;
		$exp_str="";
		foreach($final_exp as $v){
			if($exp_str ==  ""){
				$exp_str.="'".$exp[$v]."'";
			}else{
				$exp_str.=",'".$exp[$v]."'";
			}
		}

		$redis->hset("HFT_IV_VALUES", "EXP_STR", $exp_str);
		$redis->hset("HFT_IV_VALUES", "PREV_DT", $prev_dt);
		$redis->hset("HFT_IV_VALUES", "CURR_DT", $current_dt);
		
		$sql="select close from hft_db_data.angel_nse_indexes_1min where nse_symbol='$script' and date(adate)='$prev_dt' order by adate desc limit 1";
		print("Prev Close : ".$sql."\n");
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		$prev_close=$tres[0]['close'];
		$redis->hset("HFT_IV_VALUES", "PREV_CLOSE", $prev_close);

		$sql="select script_token from angel_script_list where script_name='$script' and script_type='FUTIDX' and datediff(STR_TO_DATE(script_expiry, '%d%b%Y'),'$current_dt') >=0 order by STR_TO_DATE(script_expiry, '%d%b%Y') limit 1";
		print("Fut Close : ".$sql."\n");
		$res=$this->db->query($sql);
		$data=$res->result_array();
		$fut_code=$data[0]['script_token'];
		$redis->hset("HFT_IV_VALUES", "FUT_TOKEN", $fut_code);
		
		$delete_older_data=array('tmp_angel_daily_options_data', 'angel_daily_greeks_data');

		foreach($delete_older_data as $v){
			$sql="delete from $v where adate < date_add(NOW(), INTERVAL -3 day)";
			$res=$this->db->query($sql);
		}
		####### Forward IV Calculation
		$strike_price=$this->getATMPrice($prev_close, 50);

		$sql="select *,dateDiff('day',NOW(), parseDateTimeBestEffort(symbol_expiry)) as edays1 from hft_db_data.angel_nse_iv_data_daily where  date(adate)='$prev_dt' and strike_price='$strike_price' and Upper(formatDateTime(parseDateTimeBestEffort(symbol_expiry),'%d%b%Y')) in ($exp_str) order by symbol_expiry asc";
		print("Forward IV : ".$sql."\n");
		$click_state=$click_db->select($sql); 
		$tres=$click_state->rows();
		print_r($tres);
		foreach($tres as $v1){
			$forward_iv=$this->calculateIVValue($prev_close, $strike_price, 0, $v1['edays1'], $v1['c_call_ltp'], $v1['c_put_ltp']);
			$redis->hset("HFT_IV_VALUES", "FIV_".$v1['symbol_expiry'], $forward_iv);
			$redis->hset("HFT_IV_VALUES", "CIV_".$v1['symbol_expiry'], $v1['c_iv_val']);
			$redis->hset("HFT_IV_VALUES", "EDAYS_".$v1['symbol_expiry'], $v1['edays1']);
		}

		$redis_keys=$redis->keys("resis_iv*");
		if($redis_keys){
			foreach($redis_keys as $v){
				$redis->expire($v,1);
			}
		}

	}



	function getExpiriesForToday($expiries, $today = 1, $today_month=1) {
		// Sort expiries in ascending order
		sort($expiries);
		if(count($expiries) == 3){
			return [$expiries[0], $expiries[1], $expiries[2]];
		}
		if($today == 1){
			$today = date('Y-m-d');
			$today_month=date('Y-m');
		}
		$nearestFirst = null;
		$nearestSecond = null;
		$lastMonthly = null;
		$nextMonthly = null;
		$prev_exp = null;
		$month_change=0;
		foreach ($expiries as $expiry) {
			print("Current Exp : $expiry\n");
			// Find the last Thursday of the month for the expiry
			$expiryMonth = date('Y-m', strtotime($expiry));
	
			// Check for the nearest expiries
			if ($expiry >= $today) {
				if ($nearestFirst === null) {
					$nearestFirst = $expiry;
					continue;
				} elseif ($nearestSecond === null) {
					$nearestSecond = $expiry;
					continue;
				}
			}
			print("Prev Exp : $prev_exp\n");
			if($nearestFirst != null && $nearestSecond != null){
				if($prev_exp != null){
					$prevExpiryMonth = date('Y-m', strtotime($prev_exp));
					if($expiryMonth != $prevExpiryMonth){
						$lastMonthly = $prev_exp;
					}
				}
				if($lastMonthly != null){
					return [$nearestFirst, $nearestSecond, $lastMonthly];
				}
				$prev_exp=$expiry;
			}
		}
	}

	function getExpiryFormats($dt)
	{
                $dateTime = DateTime::createFromFormat('dMY', $dt);
                $formattedDate = $dateTime->format('j M Y');
                return $formattedDate; // Outputs: 9 JAN 2025
        }

}
