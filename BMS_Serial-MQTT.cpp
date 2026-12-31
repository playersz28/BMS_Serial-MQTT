//
//	BMS_Serial_to_MQTT
//
//	Read data from serial port on JBD BMS and send to Telegraf via MQTT.
//	Data is also broadcast on network for anything else to pick it up (eg:phone app)
//
//
//	developed for ESP32 platform
//	compile with "DOIT ESP32 DEVKIT V1" board setting
//

#include <Arduino.h>
#include <ESP32_MQTTv5.h>
#include <WiFi.h>
#include <AsyncTCP.h>
#include <ESPAsyncWebServer.h>
#include <ElegantOTA.h>          // 1
#include <ArduinoJson.h>

// --- Configuration ---
#define		NETWORK_NAME		"my-net-name"
#define		NETWORK_PASSWORD	"my-net-password"
#define		MQTT_IP				"127.0.0.1"  // IP of MQTT server

#define   ELEGANTOTA_USE_ASYNC_WEBSERVER	1

// type of MQTT data publish
#define		USE_JSON

#define		BATTERY_VALUE		1			// used for blinking the battery number
// MAC addresses
#if BATTERY_VALUE == 1
		#define		BATTERY_DBG			"Battery01::"
		#define		BATTERY_NUM			"battery01"
		#define		METER_NAME			"bms01"
		#define		OTA_MESSAGE			"You are connected to " BATTERY_NUM "  To upload via OTA go to /update on this IP address"
		#define		BATTERY_STATUS		"trailer/batteries/battery01/status"
		#define		BATTERY_ALERT		"trailer/batteries/battery01/alert"
		String clientId = "ESP32Client-battery01";
#else
		#define		BATTERY_DBG			"Battery02::"
		#define		BATTERY_NUM			"battery02"
		#define		METER_NAME			"bms02"
		#define		OTA_MESSAGE			"You are connected to " BATTERY_NUM "  To upload via OTA go to /update on this IP address"
		#define		BATTERY_STATUS		"trailer/batteries/battery02/status"
		#define		BATTERY_ALERT		"trailer/batteries/battery02/alert"
		String clientId = "ESP32Client-battery02";
#endif

// the IP address for the shield:
IPAddress my_ip(10, 42, 0, 14 + BATTERY_VALUE);    

#define 	TOPIC		"trailer/batteries/" BATTERY_NUM
#define 	GAUGES		TOPIC "/gauges"
#define 	CELLS		TOPIC "/cells"
#define 	GENERAL		TOPIC "/general"
#define 	BMSINFO		TOPIC "/bmsinfo"
#define		PORT		1883

#define	NUM_GAUGES	6		// voltage, current, rmaining capacity, nominal capacity, temperature 1, temperature 2
#define MAX_CELLS	32		// add one for quantity of cells
#define NUM_GENERAL	10		// Cycle Times, Date Manufactured, Balanced State Low, Balanced State High, Protection State, Software Version, RSOC, MOSFET Control Status, Battery Serial Number
#define	NUM_BMSINFO	1		// bms information string

#define RXD2 16
#define TXD2 17

//
int checkSerial( byte* buff );
void Request03();
void Request04();
void Request05();
float MakeFloatFromBytes(byte b1, byte b2);

const char* 	ssid = NETWORK_NAME;
const char* 	password = NETWORK_PASSWORD;
const char* 	mqtt_server = MQTT_IP;
uint16_t 		mqtt_port   = 1883;

char					msg[50];
long					lSerialFailCount = 0;
int						iCurrentRequest = 0;	// set to 3, 4 or 5
int						iWiFiCount = 5;
unsigned long previousMillis = 0;   // Stores the last time the event triggered
#define PROCESS_INTERVAL	5000	// Desired loop interval (5 second)

// --- Global Objects ---
WiFiClient wifiClient;
ESP32_MQTTv5 mqtt;

unsigned long lastMsgTime = 0;

// for OTA updates
AsyncWebServer server(80);

// --- Functions ---
// Basic HTML structure with a placeholder for dynamic data
const char index_html[] PROGMEM = R"rawliteral(
<!DOCTYPE html>
<html>
<head>
    <title>ESP32 Async Server</title>
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <style>
        body { font-family: Arial, sans-serif; text-align: center; margin-top: 50px; }
        h1 { color: #333; }
        p { font-size: 1.2rem; }
    </style>
</head>
<body>
    <h1>ESP32 Async Web Server</h1>
    <p>Uptime: <strong>%UPTIME%</strong> seconds</p>
    <p>This is <strong>%BATTERY%</strong></p>
    <p><a href="/update"><button>Go to OTA Update page</button></a></p>
</body>
</html>
)rawliteral";

// Replaces placeholders like %UPTIME% with actual values
String processor(const String& var) {
    if (var == "UPTIME") {
        return String(millis() / 1000);
    	}

    if (var == "BATTERY") {
        return String(BATTERY_NUM);
    	}

    return String();
	}

void onWiFiEvent(WiFiEvent_t event, WiFiEventInfo_t info) {
	Serial.print("Event reason codes: ");
	Serial.print(event); // Prints the numerical reason code
	Serial.print("-");
	Serial.println(info.wifi_sta_disconnected.reason); // Prints the numerical reason code
	}

void setup_wifi() {

	delay(10);

  	Serial.print(BATTERY_DBG);
	Serial.print("\nConnecting to ");
	Serial.println(ssid);

	//^WiFi.setMinSecurity(WIFI_AUTH_WPA_PSK);
	//WiFi.mode(WIFI_STA);
	//^WiFi.setHostname(BATTERY_NUM);
	//WiFi.config(ip, ip_gateway, ip_subnet);
	WiFi.config(my_ip);

	WiFi.onEvent(onWiFiEvent);
	
	WiFi.begin(ssid, password);

	while (WiFi.status() != WL_CONNECTED) {
		delay(500);
		Serial.print(".");
		}

	Serial.print(BATTERY_DBG);
	Serial.print("\nWiFi connected -> ");
	Serial.print("IP address: ");
	Serial.print(WiFi.localIP());
	Serial.print("  Signal strength: ");
	Serial.println(WiFi.RSSI());
	}

// Callback triggered when a message arrives on a subscribed topic
void callback(char* topic, byte* payload, unsigned int length) {
	Serial.print("Message arrived [");
	Serial.print(topic);
	Serial.print("]: ");

	std::string msg = "";
	for (unsigned int i = 0; i < length; i++) {
		msg += (char)payload[i];
		}
	Serial.println(msg.c_str());
	}

void onDisconnected(MQTTReasonCode reason) {
  	Serial.printf("[MQTT] Disconnected — reason: 0x%02X (%d) (auto-reconnect active)\n", (int)reason, (int)reason);
	}

void onError(MQTTReasonCode code, const String &msg) {
  	Serial.printf("[MQTT] Error [0x%02X]: %s\n", (int)code, msg.c_str());
	}

void onMessage(const MQTTMessage &msg) {
	Serial.printf("[MQTT] [subId=%lu] %s  QoS%d: %s\n", msg.subscriptionIdentifier, msg.topic.c_str(), msg.qos, msg.payload.c_str());
	}


void reconnect()
{
	// Loop until we're reconnected
	while (!mqtt.connected())
	{
		// if LED is on for extended time then stuck trying to connect
		digitalWrite(LED_BUILTIN, HIGH);   // turn the LED on (HIGH is the voltage level)
		Serial.print(BATTERY_DBG);
		Serial.print("Attempting MQTT connection...");

		// Last Will: broker publishes "offline" if the ESP32
		// disappears without a clean MQTT disconnect.
		mqtt.setWill(BATTERY_NUM, "offline", true, 1);

		// Attempt to connect
		if (mqtt.connect(clientId.c_str()))
		{
			digitalWrite(LED_BUILTIN, LOW);    // turn the LED off by making the voltage LOW
			Serial.println("connected");
		}
		else
		{
			Serial.print("failed, rc=");
			Serial.print(mqtt.lastReasonCode());
			Serial.println(" try again in 5 seconds");
			delay(5000);
		}
	}
}

// blink onboard LED to indicate which battery the board is connected to
void blinky( int iTimes )
{
	while( iTimes-- > 0 )
	{
		digitalWrite(LED_BUILTIN, HIGH);   // turn the LED on (HIGH is the voltage level)
		delay(250);                       // wait for a second
		digitalWrite(LED_BUILTIN, LOW);    // turn the LED off by making the voltage LOW
		delay(250);                       // wait for a second
	}

}

void setup()
{
	Serial.begin(115200);

  	// initialize digital pin LED_BUILTIN as an output.
	pinMode(LED_BUILTIN, OUTPUT);

	blinky( BATTERY_VALUE );		// blink LED to indicate which battery will be reported
	delay( 1000 );
	blinky( BATTERY_VALUE );

	Serial.print(BATTERY_DBG);
	Serial.print("Attempting connection to """); Serial.print(ssid); Serial.println("""");

	setup_wifi();

	mqtt.begin(wifiClient, MQTT_IP, PORT);

	mqtt.setBufferSize(1024);

	mqtt.setKeepAlive(30);
	mqtt.setCleanStart(true);
	mqtt.setSessionExpiry(300);
	mqtt.setTopicAliasMaximum(10);

	MQTTProperties willProps;
	willProps.setWillDelay(5);
	willProps.setContentType("text/plain");
	Serial.print("Lastwill:"); Serial.println(BATTERY_STATUS);
	mqtt.setWill(BATTERY_STATUS, "offline", 1, true, &willProps);

	mqtt.setAutoReconnect(true, 2000, 60000);

	mqtt.onConnect([](){
		Serial.println("[MQTT] Connected!");

		MQTTProperties onlineProps;
		onlineProps.setContentType("text/plain");
		mqtt.publish(BATTERY_STATUS, "online", 1, true, &onlineProps);
		});

  	mqtt.onDisconnect([](MQTTReasonCode reason) {
    	Serial.printf("[MQTT] Disconnected. Reason: 0x%02X (%d)\n", reason, reason);
  		});

  	mqtt.onMessage([](const MQTTMessage &msg) {
    	Serial.printf("[MQTT] Message on [%s] QoS%d: %s\n", msg.topic.c_str(), msg.qos, msg.payload.c_str());
		if (msg.hasTopicAlias)
			Serial.printf("       (via alias %u)\n", msg.topicAlias);
		if (msg.contentType.length())
			Serial.printf("       Content-Type: %s\n", msg.contentType.c_str());
		if (msg.messageExpiry)
			Serial.printf("       Expiry: %lu s\n", msg.messageExpiry);
		});

	mqtt.onError([](MQTTReasonCode code, const String &errMsg) {
    	Serial.printf("[MQTT] Error [0x%02X]: %s\n", (int)code, errMsg.c_str());
  		});

	mqtt.onAuth([](MQTTReasonCode reason, const MQTTProperties &props) {
		Serial.printf("[MQTT] AUTH challenge — reason: 0x%02X\n", reason);
		MQTTProperties resp;
		resp.setAuthenticationMethod("CUSTOM_METHOD");
		uint8_t authData[] = {0xDE, 0xAD, 0xBE, 0xEF};
		resp.setAuthenticationData(authData, sizeof(authData));
		mqtt.auth(CONTINUE_AUTHENTICATION, resp);
		});

	Serial.printf("Client ID: %s\n", clientId.c_str());
	mqtt.connect(clientId);

	// Route for Root / Web Page (serves the template html string)
	server.on("/", HTTP_GET, [](AsyncWebServerRequest *request) {
		request->send(200, "text/html", index_html, processor); //
		});

	ElegantOTA.begin(&server);    // Start ElegantOTA
	server.begin();
	
	//bMQTTConnected = false;
	
	delay(1000);

	Serial.print(BATTERY_DBG);
	Serial.println("====    JBD BMS Serial to MQTT    ====");
	
	Serial2.begin(9600, SERIAL_8N1, RXD2, TXD2);  // comms port for BMS
}

void loop() {

	byte 	inBuff[128];
	int		bytesIn;
	//float	flValue = 0;
	int		iCounter;
	int		iDataPointer;
	int		iDataLength;
	char	string_buffer[256];
	String	strFormatted;

	JsonDocument gauges;
	JsonDocument cells;
	JsonDocument general;
	JsonDocument bmsinfo;

	char json_output[256];

	// 0x04 return data, data_length/2 = number of cells
	float	flCellVolts[32];		// individual cell voltages
	int		iNumberOfCells;			// valid cells in array

	// 0x03 return data
	float			flTotalVoltage;
	float			flCurrent;
	float 			flResidualCapacity;
	float			flNominalCapacity;
	int				iCycleTimes;
	unsigned int	iDateManufactured;
	unsigned int	iBalancedStateLow;		// bit pattern, 1st 16 cells, 0 = off, 1 = on
	unsigned int	iBalancedStateHigh;		// bit pattern, 2nd 16 cells, 0 = off, 1 = on
	unsigned int	iProtectionState;		// bit pattern, 0 = unprotected, 1 = protected
	byte			iSoftwareVersion;		// 0x10 -> v1.0, 1 byte field
	byte			iRSOC;					// percentage of remaining capacity, 1 byte field
	byte			iMOSFETControlStatus;	// MOSFET status indicatore, bit0 indicates charging, bit 1 indicates discharging, 0 = closing, 1 = opening
	byte			iBatterySerialNumber;	// 4S?
	byte			iNTCQuantity;			// number of temp sensors
	//int				iNTCContent;			// temp values
	float			flTempValues[4];		// space for 4 temperature values


	if (WiFi.status() != WL_CONNECTED) {
		WiFi.reconnect();
		delay(500);
		return;
		}

	// check for OTA
	ElegantOTA.loop();

	mqtt.loop();

	// Check if the specified interval has passed
	if (mqtt.connected() && (millis() - previousMillis > PROCESS_INTERVAL)) {
//	if (mqtt.connected() && millis() - previousMillis > 5000) {

	    // Save the last time you blinked the LED
    	previousMillis = millis();

		if(mqtt.connected())
		{
			MQTTProperties props;
			props.setPayloadFormat(1);
			props.setContentType("text/plain");
			mqtt.publish(BATTERY_ALERT, "QoS2 heartbeat", 2, false, &props);
			Serial.println("[MQTT] QoS-2 alert published");
		}
		/*else
		{
			reconnect();
		}*/

		Serial.println("Requesting battery data...");

		// Ensure the MQQT client stays connected
		//^if (!mqtt.connected()) {
		//^	reconnect();
		//^	}

		//Serial.println("Requesting 03 data");
		Request03();
		
		bytesIn = checkSerial(&inBuff[0]);
		//Serial.print("Bytes Rcvd = "); Serial.println(bytesIn);

		if( inBuff[0] == 0xdd and inBuff[1] == 0x03 ){
			// basic data
			//
			//	0  1  2  3  4  5  6  7  8  9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33
			// DD 03 00 1B 05 33 00 00 26 FC 27 10 00 00 2A AE 00 00 00 00 00 00 21 64 03 04 02 0B 8C 0B 8F FB BD 77

			iDataLength = (inBuff[2] * 256 + inBuff[3])/2;

			flTotalVoltage = MakeFloatFromBytes(inBuff[4], inBuff[5])/100.;
			flCurrent = MakeFloatFromBytes(inBuff[6], inBuff[7])/100.;
			flResidualCapacity = MakeFloatFromBytes(inBuff[8], inBuff[9])/100.;
			flNominalCapacity = MakeFloatFromBytes(inBuff[10], inBuff[11])/100.;

			iCycleTimes = (inBuff[12] * 256 + inBuff[13]);
			iDateManufactured = (inBuff[14] * 256 + inBuff[15]);

			iBalancedStateLow = (inBuff[16] * 256 + inBuff[17]);
			iBalancedStateHigh = (inBuff[18] * 256 + inBuff[19]);


			iProtectionState = (inBuff[20] * 256 + inBuff[21]);

			iSoftwareVersion = inBuff[22];
			
			iRSOC = inBuff[23];
			
			iMOSFETControlStatus = inBuff[24];
			
			iBatterySerialNumber = inBuff[25];
			
			iNTCQuantity = inBuff[26];

			if(iNTCQuantity > 0)
				flTempValues[0] = (MakeFloatFromBytes(inBuff[27], inBuff[28])-2731)/10.;
			if(iNTCQuantity > 1)
				flTempValues[1] = (MakeFloatFromBytes(inBuff[29], inBuff[30])-2731)/10.;

			/*Serial.print("Total Voltage = "); Serial.println(flTotalVoltage, DEC);
			Serial.print("Current = "); Serial.println(flCurrent, DEC);
			Serial.print("Residual Capacity = "); Serial.println(flResidualCapacity, DEC);
			Serial.print("Nominal Capacity = "); Serial.println(flNominalCapacity, DEC);
			Serial.print("Cycle Times = "); Serial.println(iCycleTimes, DEC);
			Serial.print("Date Manufactured = "); Serial.println(iDateManufactured, HEX);
			Serial.print("Balanced State Low = "); Serial.println(iBalancedStateLow, BIN);
			Serial.print("Balanced State High = "); Serial.println(iBalancedStateHigh, BIN);
			Serial.print("Protection State = "); Serial.println(iProtectionState, BIN);
			Serial.print("Software Version = "); Serial.println(iSoftwareVersion, HEX);
			Serial.print("RSOC = "); Serial.println(iRSOC, HEX);
			Serial.print("MOSFET Control Status = "); Serial.println(iMOSFETControlStatus, BIN);
			Serial.print("Battery Serial Number = "); Serial.println(iBatterySerialNumber, HEX);
			Serial.print("NTC Quantity = "); Serial.println(iNTCQuantity, DEC);
			if(iNTCQuantity > 0)
				Serial.print("Temperature 1 = "); Serial.println(flTempValues[0], DEC);
			if(iNTCQuantity > 1)
				Serial.print("Temperature 2 = "); Serial.println(flTempValues[1], DEC);*/

			gauges["meter"] = METER_NAME;
			gauges["voltage"] = flTotalVoltage;
			gauges["current"] = flCurrent;
			gauges["residual_capacity"] = flResidualCapacity;
			gauges["nominal_capacity"] = flNominalCapacity;
			gauges["percent_capacity"] = flResidualCapacity / flNominalCapacity;
			
			if(iNTCQuantity > 0) {
				gauges["temperature01"] = flTempValues[0];
			}
			if(iNTCQuantity > 1) {
				gauges["temperature02"] = flTempValues[1];
			}
	
			serializeJson(gauges,json_output);

			//Serial.println(json_output);
			
			if (mqtt.publish(GAUGES, json_output) == true) {
					//Serial.println("Success sending message");
				} else {
					//Serial.println("Error sending message");
				}

			general["meter"] = METER_NAME;
			general["date_manufactured"] = iDateManufactured;
			general["cycle_times"] = iCycleTimes;
			general["balanced_state_low"] = iBalancedStateLow;
			general["balanced_state_high"] = iBalancedStateHigh;
			general["protection_state"] = iProtectionState;
			general["software_version"] = iSoftwareVersion;
			general["rsoc"] = iRSOC;
			general["mosfet_control_status"] = iMOSFETControlStatus;
			general["battery_serial_number"] = iBatterySerialNumber;

			serializeJson(general,json_output);

			//Serial.println(json_output);
			
			if (mqtt.publish(GENERAL, json_output) == true) {
					//Serial.println("Success sending message");
				} else {
					//Serial.println("Error sending message");
				}
		}
			
		mqtt.loop();
		
		//Serial.println("Requesting 04 data");
			Request04();
		bytesIn = checkSerial( &inBuff[0]);
		//Serial.print("Bytes Rcvd = "); Serial.println(bytesIn);

		if( inBuff[0] == 0xdd and inBuff[1] == 0x04 ){
			// battery voltages
			//
			//	0  1  2  3  4  5  6  7  8  9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33
			// DD 04 00 08 0C FA 0D 05 0D 03 0D 02 FE C1 77
			//
			iNumberOfCells = (inBuff[2] * 256 + inBuff[3])/2;
			//Serial.print( "Battery has "); Serial.print(iNumberOfCells,DEC); Serial.println(" cells");

			if( iNumberOfCells > 0 ){
				iDataPointer = 4;	// first cell data location in buffer
				for( iCounter = 0; iCounter < iNumberOfCells; iCounter++ ){
					flCellVolts[iCounter] = MakeFloatFromBytes(inBuff[iDataPointer], inBuff[iDataPointer+1])/1000.;
					iDataPointer += 2;
				}

				// if connected to MQTT broker then publish the info
				if( mqtt.connected() ) {
	#ifndef USE_JSON
					iDataPointer = 4;	// first cell data location in buffer
					snprintf (msg, 50, "%f", iNumberOfCells);	mqtt.publish("trailer/batteries/battery1/cells/quantity", msg);
					for( iCounter = 1; iCounter <= iNumberOfCells; iCounter++ ){
						sprintf(string_buffer, "trailer/batteries/battery1/cells/cell%02d", iCounter);
						snprintf (msg, 50, "%.4f", (MakeFloatFromBytes(inBuff[iDataPointer], inBuff[iDataPointer+1])/1000)); mqtt.publish(string_buffer, msg);
						iDataPointer += 2;
					}
	#endif

					cells["meter"] = METER_NAME;
					iDataPointer = 4;	// first cell data location in buffer
					cells["quantity"] = iNumberOfCells;
					for( iCounter = 1; iCounter <= iNumberOfCells; iCounter++ ){
						sprintf(string_buffer, "cell%02d", iCounter);
						cells[string_buffer] = MakeFloatFromBytes(inBuff[iDataPointer], inBuff[iDataPointer+1])/1000.;
						iDataPointer += 2;
					}
					serializeJson(cells,json_output);
		
					if (mqtt.publish(CELLS, json_output) == true) {
							//Serial.println("Success sending message");
						} else {
							//Serial.println("Error sending message");
						}
				}
				
				
			}

			/*for( iCounter = 0; iCounter < iNumberOfCells; iCounter++ ) {
				Serial.print("Cell "); Serial.print(iCounter); Serial.print(" = "); Serial.println(flCellVolts[iCounter],DEC);
			}*/
		}

		mqtt.loop();
		
		//Serial.println("Requesting 05 data");
			Request05();
		bytesIn = checkSerial( &inBuff[0]);
		//Serial.print("Bytes Rcvd = "); Serial.println(bytesIn);

		if( inBuff[0] == 0xdd and inBuff[1] == 0x05 ){
			// hardware information
			//
			//	0  1  2  3  4  5  6  7  8  9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33
			// DD 05 00 19 4A 42 44 2D 53 50 30 34 53 30 32 38 2D 4C 34 53 2D 31 35 30 41 2D 42 2D 55 FA 01 77
			//
			char	myBuffer[256];
			
			//String myString = (char*)inBuff[4];
			//Serial.println(myString.c_str());
			
			// if connected to MQTT broker then publish the info
			if( mqtt.connected() ) {
				bmsinfo["meter"] = METER_NAME;
				iDataPointer = 4;
				iCounter = inBuff[3];
				//Serial.print("Buffer contains "); Serial.println(iCounter);
				for( ; iCounter > 0; iCounter-- ) {
					myBuffer[iDataPointer - 4] = inBuff[iDataPointer];
					iDataPointer++;
				}
				myBuffer[ iDataPointer - 4 ] = 0;
				
	#ifndef USE_JSON
				snprintf (msg, 50, "%s", myBuffer);	mqtt.publish("trailer/batteries/battery1/bmsinfo/name", msg);
	#endif
				
				bmsinfo["name"] = myBuffer;
				serializeJson(bmsinfo,json_output);

				if (mqtt.publish(BMSINFO, json_output) == true) {
						//Serial.println("Success sending message");
					} else {
						//Serial.println("Error sending message");
					}
			}
			
			/*for( ; iCounter > 0; iCounter-- ) {
				Serial.print( char(inBuff[iDataPointer]) );
				iDataPointer++;
			}
			Serial.println();*/
		}

		mqtt.loop();
		
		blinky( BATTERY_VALUE );		// blink LED to indicate which battery will be reported
	}
	//delay(5000);

	mqtt.loop();
	

/*
  // Non-blocking timer to publish telemetry data
  unsigned long now = millis();
  if (now - lastMsgTime > 5000) {
    lastMsgTime = now;
    
    String payload = "Hello from PlatformIO! Uptime: " + String(now / 1000) + "s";
    Serial.print("Publishing message: ");
    Serial.println(payload);
    
    client.publish(topic_publish, payload.c_str());
  }*/
}


//	convert two byte values to a float
//
//	b1 is hi byte, b2 is lo byte in 2 byte value field
//
float MakeFloatFromBytes(byte b1, byte b2) {
	//float flVal;

	if(b1 & 0x80)
	{
		//Serial.println("Negative Number");
		return (float)((~((short)b1 * 256 + (short)b2)) & 0x7fff) * -1.0;
	}
	else
		return (float)((short)b1 * 256 + (short)b2);
/*
	Serial.print("Input = "); Serial.print(b1, HEX);Serial.print(" - "); Serial.print(b2, HEX); Serial.print("  Mid = "); Serial.print( (b1 & 0x7f) << 8, HEX ); Serial.print( " - " ); Serial.println( b2, HEX );
	
	if( b1 & 0x80 ) {
		flVal = ((float)((byte)~b1 << 8 + (byte)b2)) * -1.0;
		Serial.println("Negative value");
	}
	else
		flVal = ((float)((byte)b1 << 8 + (byte)b2));

	Serial.print(" Result = "); Serial.println( flVal, DEC);

	return flVal;
	
	Serial.print("Input = "); Serial.print(b1, HEX);Serial.print(" - "); Serial.print(b2, HEX); Serial.print("  Mid = "); Serial.print( (b1 & 0x7f) << 8, HEX ); Serial.print( " - " ); Serial.print( b2, HEX );
	
	flVal = float( (short)(byte)(b1 & 0x7f) << 8 | (byte)b2 );

	if( b1 & 0x80 ) {
		//flVal -= 32768.0;
		flVal = flVal * -1.0;
	}
	
	Serial.print(" Result = "); Serial.println( flVal, DEC);
	
	
	return flVal;*/
}

//	send request for 0x03 data block
//
void Request03() {
	iCurrentRequest = 3;
    Serial2.write(0xdd);
    Serial2.write(0xa5);
    Serial2.write(0x03);
    Serial2.write(0x00);
    Serial2.write(0xff);
    Serial2.write(0xfd);
    Serial2.write(0x77);
}

//	send request for 0x04 data block
//
void Request04() {
	iCurrentRequest = 4;
    Serial2.write(0xdd);
    Serial2.write(0xa5);
    Serial2.write(0x04);
    Serial2.write(0x00);
    Serial2.write(0xff);
    Serial2.write(0xfc);
    Serial2.write(0x77);
}

//	send request for 0x05 data block
//
void Request05() {
	iCurrentRequest = 5;
    Serial2.write(0xdd);
    Serial2.write(0xa5);
    Serial2.write(0x05);
    Serial2.write(0x00);
    Serial2.write(0xff);
    Serial2.write(0xfb);
    Serial2.write(0x77);
}

int checkSerial( byte* buff ) {
	byte ch;
	int	count = 0;
	
	//while (!Serial2.available());
	//ss->enableTx(true);
	//while (Serial.available()) {
	//	ch = Serial.read();
	//	ss->write(ch);
	//}
	//ss->enableTx(false);
	// wait 1 second for the reply from SOftwareSerial if any
	delay(1000);
	if (Serial2.available()) {
		//Serial.print("\nResult:");
		while (Serial2.available()) {
			ch = (byte)Serial2.read();
			*buff++ = ch;
			count++;
			//Serial.print(ch < 0x01 ? " 0" : " ");
			//Serial.print(ch, HEX);
		}
		//Serial.println();
	}
	else {
		lSerialFailCount++;
		Serial.print("No response from request "); Serial.print( iCurrentRequest ); Serial.print(", Fail number "); Serial.println( lSerialFailCount );
	}

	return count;
}


