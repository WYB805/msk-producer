// const { app } = require('@azure/functions');
const { Kafka, Partitioners } = require('kafkajs');

// Kafka 配置
const kafka = new Kafka({
    clientId: 'my-app',
    brokers: ['b-6.jinxuane2ecluster.v2tnh0.c22.kafka.us-east-1.amazonaws.com:9096',
'b-5.jinxuane2ecluster.v2tnh0.c22.kafka.us-east-1.amazonaws.com:9096',
'b-4.jinxuane2ecluster.v2tnh0.c22.kafka.us-east-1.amazonaws.com:9096',
'b-3.jinxuane2ecluster.v2tnh0.c22.kafka.us-east-1.amazonaws.com:9096',
'b-2.jinxuane2ecluster.v2tnh0.c22.kafka.us-east-1.amazonaws.com:9096',
'b-1.jinxuane2ecluster.v2tnh0.c22.kafka.us-east-1.amazonaws.com:9096'], // MSK Bootstrap Server
    ssl: true,
    sasl: {
        mechanism: 'scram-sha-512', // SCRAM-SHA-512 认证
        username: 'user1', // 替换为你的用户名
        password: '789456123' // 替换为你的密码
    }
});

const producer = kafka.producer({
    createPartitioner: Partitioners.LegacyPartitioner
});

// 发送 JSON 数据到 Kafka
const sendJsonData = async (topic, jsonData) => {
    await producer.send({
        topic,
        messages: [{ value: JSON.stringify(jsonData) }, { value: JSON.stringify(jsonData) }, { value: JSON.stringify(jsonData) }, { value: JSON.stringify(jsonData) }, { value: JSON.stringify(jsonData) }, { value: JSON.stringify(jsonData) }]
    });
    console.log(`Message sent to topic ${JSON.stringify(jsonData)}`);
    console.log(`sent to successfully `);

    // try {

    //     //console.log(`Message sent to topic ${topic}`);
    // } catch (error) {
    //     console.error(`Failed to send message: ${error}`);
    // }
};

async function main() {
    await producer.connect();
    while (true) {
        const jsonData = {
            name: 'Alice',
            age: 30,
            city: 'Wonderland',
            timestamp: new Date().toISOString()
        };


        await sendJsonData('json-msk', jsonData); // 发送数据到 Kafka Topic: json-test
        await new Promise(resolve => setTimeout(resolve, 1000));
    }



    await producer.disconnect();
    context.log('Kafka message sent successfully.');
}

main().catch(() => {
     console.log("Error occurred: ", err);
     process.exit(1);
});
// Azure Function 定时触发器，每 1 分钟执行一次
// app.timer('KafkaTimerFunction', {
//     schedule: '0 */1 * * * *', // 每 1 分钟触发
//     handler: async (myTimer, context) => {
//         await producer.connect();

//         const jsonData = {
//             name: 'Alice',
//             age: 30,
//             city: 'Wonderland',
//             timestamp: new Date().toISOString()
//         };

//         await sendJsonData('json-test', jsonData); // 发送数据到 Kafka Topic: json-test

//         await producer.disconnect();
//         context.log('Kafka message sent successfully.');
//     }
// });

// 监听进程退出，确保 Kafka 生产者优雅关闭
process.on('SIGINT', async () => {
    console.log('Shutting down gracefully...');
    await producer.disconnect();
    process.exit(0);
});