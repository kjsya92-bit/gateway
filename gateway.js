/**
 * 스마트팜 엣지 게이트웨이
 * WebSocket을 통해 PLC와 클라우드 백엔드를 연결
 *
 * 하드웨어: Raspberry Pi 4 / Industrial PC
 * 위치: 공장/농장 (PLC와 동일 네트워크)
 */

const WebSocket = require('ws');
const net = require('net');

// 설정
const CLOUD_WS_URL = 'wss://api.smartfarm.com/plc/gateway';
const NUTRIENT_PLC_HOST = '192.168.0.10';  // 양액기 PLC
const MIXING_PLC_HOST = '192.168.1.100';   // 혼합기 PLC
const PLC_PORT = 2004;
const RECONNECT_INTERVAL = 5000;

class EdgeGateway {
  constructor() {
    this.cloudWs = null;
    this.nutrientPLC = null;  // 양액기 PLC 연결
    this.mixingPLC = null;    // 혼합기 PLC 연결
    this.connected = false;
  }

  /**
   * 게이트웨이 시작
   */
  start() {
    console.log('Edge Gateway Starting...');
    this.connectToCloud();
    this.connectToNutrientPLC();
    this.connectToMixingPLC();
    this.startHeartbeat();
  }

  /**
   * 클라우드 백엔드 연결 (WebSocket)
   */
  connectToCloud() {
    console.log(`Connecting to Cloud: ${CLOUD_WS_URL}`);

    this.cloudWs = new WebSocket(CLOUD_WS_URL, {
      headers: {
        'Authorization': 'Bearer YOUR_GATEWAY_TOKEN',
        'Gateway-ID': 'FARM-001'
      }
    });

    this.cloudWs.on('open', () => {
      console.log('Connected to Cloud Backend');
      this.connected = true;

      // 초기 상태 전송
      this.sendToCloud({
        type: 'GATEWAY_READY',
        gatewayId: 'FARM-001',
        timestamp: new Date().toISOString()
      });
    });

    this.cloudWs.on('message', (data) => {
      this.handleCloudMessage(JSON.parse(data));
    });

    this.cloudWs.on('close', () => {
      console.log('Disconnected from Cloud');
      this.connected = false;
      setTimeout(() => this.connectToCloud(), RECONNECT_INTERVAL);
    });

    this.cloudWs.on('error', (error) => {
      console.error('Cloud WebSocket Error:', error.message);
    });
  }

  /**
   * 양액기 PLC 연결 (TCP Socket)
   */
  connectToNutrientPLC() {
    console.log(`Connecting to Nutrient PLC: ${NUTRIENT_PLC_HOST}:${PLC_PORT}`);

    this.nutrientPLC = new net.Socket();

    this.nutrientPLC.connect(PLC_PORT, NUTRIENT_PLC_HOST, () => {
      console.log('Connected to Nutrient PLC');
    });

    this.nutrientPLC.on('data', (data) => {
      this.handleNutrientPLCData(data);
    });

    this.nutrientPLC.on('close', () => {
      console.log('Disconnected from Nutrient PLC');
      setTimeout(() => this.connectToNutrientPLC(), RECONNECT_INTERVAL);
    });

    this.nutrientPLC.on('error', (error) => {
      console.error('Nutrient PLC Socket Error:', error.message);
    });
  }

  /**
   * 혼합기 PLC 연결 (TCP Socket)
   */
  connectToMixingPLC() {
    console.log(`Connecting to Mixing PLC: ${MIXING_PLC_HOST}:${PLC_PORT}`);

    this.mixingPLC = new net.Socket();

    this.mixingPLC.connect(PLC_PORT, MIXING_PLC_HOST, () => {
      console.log('Connected to Mixing PLC');
    });

    this.mixingPLC.on('data', (data) => {
      this.handleMixingPLCData(data);
    });

    this.mixingPLC.on('close', () => {
      console.log('Disconnected from Mixing PLC');
      setTimeout(() => this.connectToMixingPLC(), RECONNECT_INTERVAL);
    });

    this.mixingPLC.on('error', (error) => {
      console.error('Mixing PLC Socket Error:', error.message);
    });
  }

  /**
   * 클라우드 명령 처리
   */
  async handleCloudMessage(message) {
    console.log('Cloud Command:', message.type);

    switch (message.type) {
      // 양액기 명령
      case 'NUTRIENT_READ_ALL':
        await this.readNutrientAllData();
        break;

      case 'NUTRIENT_READ_TANK':
        await this.readNutrientTank(message.tankNumber);
        break;

      case 'NUTRIENT_SET_TARGET':
        await this.setNutrientTargetVolume(message.tankNumber, message.volume);
        break;

      case 'NUTRIENT_CONTROL_VALVE':
        await this.controlNutrientValve(message.tankNumber, message.open);
        break;

      case 'NUTRIENT_START_SYSTEM':
        await this.startNutrientSystem();
        break;

      case 'NUTRIENT_STOP_SYSTEM':
        await this.stopNutrientSystem();
        break;

      // 혼합기 명령
      case 'READ_TANKS':
        await this.readTankLevels();
        break;

      case 'READ_SENSORS':
        await this.readPLCData();
        break;

      case 'CONTROL_MIXING':
        await this.controlMixing(message.command);
        break;

      case 'WRITE_PLC':
        await this.writePLC(message.address, message.value);
        break;

      case 'PING':
        this.sendToCloud({ type: 'PONG', timestamp: new Date().toISOString() });
        break;

      default:
        console.warn('Unknown command:', message.type);
    }
  }

  // ========== 양액기 PLC 메서드 ==========

  /**
   * 전체 양액 탱크 데이터 조회
   */
  async readNutrientAllData() {
    try {
      const tanks = [];

      // 전체 9개 탱크 조회
      for (let i = 1; i <= 9; i++) {
        const tank = await this.readNutrientTank(i);
        tanks.push(tank);
      }

      // 시스템 상태 조회
      const systemStatus = {
        running: await this.readPLCBit('M250', this.nutrientPLC),
        stopped: await this.readPLCBit('M251', this.nutrientPLC),
        pumpRunning: await this.readPLCBit('M233', this.nutrientPLC),
        scaleWaterValve: await this.readPLCBit('M230', this.nutrientPLC),
        dilutionWaterValve: await this.readPLCBit('M240', this.nutrientPLC)
      };

      // 특수 측정값 조회
      const cleanWaterVolume = await this.readPLCWordFromSocket('D70', this.nutrientPLC);
      const cleanWaterFinal = await this.readPLCWordFromSocket('D74', this.nutrientPLC);
      const dilutionWater = await this.readPLCWordFromSocket('D72', this.nutrientPLC);

      this.sendToCloud({
        type: 'NUTRIENT_ALL_DATA',
        data: {
          tanks,
          systemStatus,
          cleanWaterVolume,
          cleanWaterFinal,
          dilutionWater,
          timestamp: new Date().toISOString()
        }
      });

      console.log('Nutrient All Data sent to Cloud');

    } catch (error) {
      console.error('Error reading nutrient all data:', error);
      this.sendToCloud({
        type: 'NUTRIENT_ERROR',
        message: error.message
      });
    }
  }

  /**
   * 단일 양액 탱크 조회
   */
  async readNutrientTank(tankNumber) {
    try {
      const enabled = await this.readPLCWordFromSocket(`D${100 + (tankNumber - 1)}`, this.nutrientPLC);
      const targetVolume = await this.readPLCWordFromSocket(`D${50 + (tankNumber - 1) * 2}`, this.nutrientPLC);
      const remainingVolume = await this.readPLCWordFromSocket(`D${30 + (tankNumber - 1)}`, this.nutrientPLC);
      const chemicalCode = await this.readPLCWordFromSocket(this.getChemicalCodeAddress(tankNumber), this.nutrientPLC);
      const valveOpen = await this.readPLCBit(`M${160 + (tankNumber - 1)}`, this.nutrientPLC);

      // 측정 용량 조회 (특수 처리)
      let measuredVolume = null;
      if (tankNumber === 1) {
        measuredVolume = await this.readPLCWordFromSocket('D20', this.nutrientPLC);
      } else if (tankNumber === 3 || tankNumber === 5) {
        measuredVolume = await this.readPLCWordFromSocket('D70', this.nutrientPLC);
      } else if (tankNumber === 7 || tankNumber === 9) {
        measuredVolume = await this.readPLCWordFromSocket('D74', this.nutrientPLC);
      }

      return {
        tankNumber,
        enabled: enabled === 1,
        targetVolume,
        measuredVolume,
        remainingVolume,
        chemicalCode,
        valveOpen: valveOpen === 1,
        levelPercentage: (remainingVolume / 10000) * 100,
        status: this.calculateTankStatus(remainingVolume)
      };

    } catch (error) {
      console.error(`Error reading tank ${tankNumber}:`, error);
      return null;
    }
  }

  /**
   * 양액 탱크 목표량 설정
   */
  async setNutrientTargetVolume(tankNumber, volume) {
    try {
      const address = `D${50 + (tankNumber - 1) * 2}`;
      await this.writePLCWordToSocket(address, volume, this.nutrientPLC);

      this.sendToCloud({
        type: 'NUTRIENT_TARGET_SET',
        tankNumber,
        volume,
        success: true
      });

      console.log(`Tank ${tankNumber} target set to ${volume}ml`);

    } catch (error) {
      console.error(`Error setting target volume:`, error);
      this.sendToCloud({
        type: 'NUTRIENT_TARGET_SET',
        tankNumber,
        volume,
        success: false,
        error: error.message
      });
    }
  }

  /**
   * 양액 탱크 밸브 제어
   */
  async controlNutrientValve(tankNumber, open) {
    try {
      const address = `M${160 + (tankNumber - 1)}`;
      await this.writePLCBitToSocket(address, open, this.nutrientPLC);

      this.sendToCloud({
        type: 'NUTRIENT_VALVE_CONTROLLED',
        tankNumber,
        open,
        success: true
      });

      console.log(`Tank ${tankNumber} valve ${open ? 'OPENED' : 'CLOSED'}`);

    } catch (error) {
      console.error(`Error controlling valve:`, error);
      this.sendToCloud({
        type: 'NUTRIENT_VALVE_CONTROLLED',
        tankNumber,
        open,
        success: false,
        error: error.message
      });
    }
  }

  /**
   * 양액 시스템 시작
   */
  async startNutrientSystem() {
    try {
      await this.writePLCBitToSocket('M250', true, this.nutrientPLC);

      this.sendToCloud({
        type: 'NUTRIENT_SYSTEM_STARTED',
        success: true
      });

      console.log('Nutrient System STARTED');

    } catch (error) {
      console.error('Error starting system:', error);
      this.sendToCloud({
        type: 'NUTRIENT_SYSTEM_STARTED',
        success: false,
        error: error.message
      });
    }
  }

  /**
   * 양액 시스템 정지
   */
  async stopNutrientSystem() {
    try {
      await this.writePLCBitToSocket('M251', true, this.nutrientPLC);

      this.sendToCloud({
        type: 'NUTRIENT_SYSTEM_STOPPED',
        success: true
      });

      console.log('Nutrient System STOPPED');

    } catch (error) {
      console.error('Error stopping system:', error);
      this.sendToCloud({
        type: 'NUTRIENT_SYSTEM_STOPPED',
        success: false,
        error: error.message
      });
    }
  }

  /**
   * 탱크 번호로 약품 코드 주소 조회
   */
  getChemicalCodeAddress(tankNumber) {
    const codes = ['D150', 'D160', 'D170', 'D180', 'D190', 'D200', 'D210', 'D220', 'D230'];
    return codes[tankNumber - 1];
  }

  /**
   * 잔량 기반 탱크 상태 계산
   */
  calculateTankStatus(remainingVolume) {
    const percentage = (remainingVolume / 10000) * 100;
    if (percentage < 20) return 'LOW';
    if (percentage >= 80) return 'FULL';
    return 'NORMAL';
  }

  /**
   * 양액 PLC 데이터 처리
   */
  handleNutrientPLCData(data) {
    this.sendToCloud({
      type: 'NUTRIENT_PLC_EVENT',
      data: data.toString('hex'),
      timestamp: new Date().toISOString()
    });
  }

  /**
   * 혼합 PLC 데이터 처리
   */
  handleMixingPLCData(data) {
    this.sendToCloud({
      type: 'MIXING_PLC_EVENT',
      data: data.toString('hex'),
      timestamp: new Date().toISOString()
    });
  }

  // ========== 혼합기 PLC 메서드 ==========

  /**
   * PLC에서 탱크 레벨 조회
   */
  async readTankLevels() {
    try {
      const tankLevels = [];

      // D100~D109 조회 (10개 탱크)
      for (let i = 0; i < 10; i++) {
        const address = `D${100 + i}`;
        const value = await this.readPLCWord(address);
        tankLevels.push(value);
      }

      // 클라우드로 전송
      this.sendToCloud({
        type: 'TANK_LEVELS',
        data: tankLevels,
        timestamp: new Date().toISOString()
      });

      console.log('Tank Levels:', tankLevels);

    } catch (error) {
      console.error('Error reading tank levels:', error);
      this.sendToCloud({
        type: 'ERROR',
        message: error.message
      });
    }
  }

  /**
   * PLC 데이터 조회
   */
  async readPLCData() {
    try {
      const data = {
        tankLevels: [],
        systemStatus: await this.readPLCWord('M100'),
        mixedAmount: await this.readPLCWord('D200'),
        outputVolume: await this.readPLCWord('D202'),
        currentPhase: await this.readPLCWord('D210')
      };

      // 모든 탱크 조회
      for (let i = 0; i < 10; i++) {
        const value = await this.readPLCWord(`D${100 + i}`);
        data.tankLevels.push(value);
      }

      this.sendToCloud({
        type: 'PLC_DATA',
        data: data,
        timestamp: new Date().toISOString()
      });

    } catch (error) {
      console.error('Error reading PLC data:', error);
    }
  }

  /**
   * 혼합 시스템 제어
   */
  async controlMixing(command) {
    try {
      let address;
      switch (command) {
        case 'START':
          address = 'M200';
          break;
        case 'STOP':
          address = 'M201';
          break;
        case 'PAUSE':
          address = 'M202';
          break;
        default:
          throw new Error('Unknown command');
      }

      await this.writePLCBit(address, true);

      this.sendToCloud({
        type: 'CONTROL_SUCCESS',
        command: command,
        timestamp: new Date().toISOString()
      });

      console.log(`Control command sent: ${command}`);

    } catch (error) {
      console.error('Error controlling mixing:', error);
      this.sendToCloud({
        type: 'CONTROL_FAILED',
        command: command,
        error: error.message
      });
    }
  }

  /**
   * PLC에서 WORD 읽기 (XGT Protocol) - 기본값 혼합 PLC
   */
  readPLCWord(address) {
    return this.readPLCWordFromSocket(address, this.mixingPLC);
  }

  /**
   * 특정 PLC 소켓에서 WORD 읽기
   */
  readPLCWordFromSocket(address, socket) {
    return new Promise((resolve, reject) => {
      try {
        // XGT 읽기 요청 생성 (Java 구현과 동일)
        const request = this.buildXGTReadRequest(address, 1, 0x14);

        // PLC로 전송
        socket.write(request);

        // 응답 대기
        const timeout = setTimeout(() => {
          reject(new Error('PLC read timeout'));
        }, 3000);

        socket.once('data', (response) => {
          clearTimeout(timeout);

          // 응답 파싱 (20바이트 헤더 건너뛰기)
          if (response.length >= 22) {
            const value = response.readUInt16LE(20);
            resolve(value);
          } else {
            reject(new Error('Invalid response'));
          }
        });

      } catch (error) {
        reject(error);
      }
    });
  }

  /**
   * 특정 PLC 소켓에서 BIT 읽기
   */
  readPLCBit(address, socket) {
    return new Promise((resolve, reject) => {
      try {
        const request = this.buildXGTReadRequest(address, 1, 0x00);
        socket.write(request);

        const timeout = setTimeout(() => {
          reject(new Error('PLC read timeout'));
        }, 3000);

        socket.once('data', (response) => {
          clearTimeout(timeout);

          if (response.length >= 21) {
            const value = response.readUInt8(20) & 0x01;
            resolve(value);
          } else {
            reject(new Error('Invalid response'));
          }
        });

      } catch (error) {
        reject(error);
      }
    });
  }

  /**
   * PLC에 WORD 쓰기 - 기본값 혼합 PLC
   */
  writePLCWord(address, value) {
    return this.writePLCWordToSocket(address, value, this.mixingPLC);
  }

  /**
   * 특정 PLC 소켓에 WORD 쓰기
   */
  writePLCWordToSocket(address, value, socket) {
    return new Promise((resolve, reject) => {
      try {
        const request = this.buildXGTWriteRequest(address, [value], 0x14);
        socket.write(request);

        const timeout = setTimeout(() => {
          reject(new Error('PLC write timeout'));
        }, 3000);

        socket.once('data', (response) => {
          clearTimeout(timeout);
          resolve(true);
        });

      } catch (error) {
        reject(error);
      }
    });
  }

  /**
   * PLC에 BIT 쓰기 - 기본값 혼합 PLC
   */
  writePLCBit(address, value) {
    return this.writePLCBitToSocket(address, value, this.mixingPLC);
  }

  /**
   * 특정 PLC 소켓에 BIT 쓰기
   */
  writePLCBitToSocket(address, value, socket) {
    return new Promise((resolve, reject) => {
      try {
        const request = this.buildXGTWriteRequest(address, [value ? 1 : 0], 0x00);
        socket.write(request);

        const timeout = setTimeout(() => {
          reject(new Error('PLC write timeout'));
        }, 3000);

        socket.once('data', (response) => {
          clearTimeout(timeout);
          resolve(true);
        });

      } catch (error) {
        reject(error);
      }
    });
  }

  /**
   * XGT 읽기 요청 생성
   */
  buildXGTReadRequest(address, count, dataType) {
    const buffer = Buffer.alloc(100);
    let offset = 0;

    // 헤더 "LSIS-XGT"
    buffer.write('LSIS-XGT', offset, 'ascii');
    offset += 8;

    // Company ID
    buffer.writeUInt8(0x33, offset++);

    // PLC Info, CPU Info, Source
    buffer.writeUInt8(0x00, offset++);
    buffer.writeUInt8(0x00, offset++);
    buffer.writeUInt8(0x00, offset++);

    // Invoke ID
    buffer.writeUInt16LE(0x0001, offset);
    offset += 2;

    // Length
    const dataLength = 12 + address.length;
    buffer.writeUInt16LE(dataLength, offset);
    offset += 2;

    // Position
    buffer.writeUInt16LE(0x0000, offset);
    offset += 2;

    // Command (READ)
    buffer.writeUInt8(0x54, offset++);

    // Data Type
    buffer.writeUInt8(dataType, offset++);

    // Reserved
    buffer.writeUInt16LE(0x0000, offset);
    offset += 2;

    // Block Count
    buffer.writeUInt16LE(0x0001, offset);
    offset += 2;

    // Variable Name Length
    buffer.writeUInt8(address.length, offset++);

    // Variable Name
    buffer.write(address, offset, 'ascii');
    offset += address.length;

    // Read Count
    buffer.writeUInt16LE(count, offset);
    offset += 2;

    return buffer.slice(0, offset);
  }

  /**
   * XGT 쓰기 요청 생성
   */
  buildXGTWriteRequest(address, values, dataType) {
    const buffer = Buffer.alloc(100);
    let offset = 0;

    // 헤더 "LSIS-XGT"
    buffer.write('LSIS-XGT', offset, 'ascii');
    offset += 8;

    // Company ID
    buffer.writeUInt8(0x33, offset++);

    // PLC Info, CPU Info, Source
    buffer.writeUInt8(0x00, offset++);
    buffer.writeUInt8(0x00, offset++);
    buffer.writeUInt8(0x00, offset++);

    // Invoke ID
    buffer.writeUInt16LE(0x0001, offset);
    offset += 2;

    // Length
    const dataLength = 12 + address.length + (values.length * 2);
    buffer.writeUInt16LE(dataLength, offset);
    offset += 2;

    // Position
    buffer.writeUInt16LE(0x0000, offset);
    offset += 2;

    // Command (WRITE)
    buffer.writeUInt8(0x58, offset++);

    // Data Type
    buffer.writeUInt8(dataType, offset++);

    // Reserved
    buffer.writeUInt16LE(0x0000, offset);
    offset += 2;

    // Block Count
    buffer.writeUInt16LE(0x0001, offset);
    offset += 2;

    // Variable Name Length
    buffer.writeUInt8(address.length, offset++);

    // Variable Name
    buffer.write(address, offset, 'ascii');
    offset += address.length;

    // Write Count
    buffer.writeUInt16LE(values.length, offset);
    offset += 2;

    // Data
    values.forEach(value => {
      buffer.writeUInt16LE(value, offset);
      offset += 2;
    });

    return buffer.slice(0, offset);
  }


  /**
   * 클라우드로 메시지 전송
   */
  sendToCloud(message) {
    if (this.cloudWs && this.cloudWs.readyState === WebSocket.OPEN) {
      this.cloudWs.send(JSON.stringify(message));
    }
  }

  /**
   * 하트비트 (연결 유지)
   */
  startHeartbeat() {
    setInterval(() => {
      if (this.connected) {
        this.sendToCloud({
          type: 'HEARTBEAT',
          timestamp: new Date().toISOString()
        });
      }
    }, 30000); // 30초마다
  }
}

// 게이트웨이 시작
const gateway = new EdgeGateway();
gateway.start();

// 정상 종료 처리
process.on('SIGINT', () => {
  console.log('\nShutting down...');
  process.exit(0);
});
