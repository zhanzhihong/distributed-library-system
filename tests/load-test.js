// tests/load-test.js
import http from 'k6/http';
import { check, sleep } from 'k6';

// 测试配置：分阶段增加负载
export let options = {
  stages: [
    { duration: '20s', target: 10 },   // 20秒内逐步增加到10个虚拟用户
    { duration: '30s', target: 50 },   // 30秒内逐步增加到50个虚拟用户
    { duration: '20s', target: 0 },    // 20秒内逐步减少到0
  ],
  thresholds: {
    http_req_duration: ['p(95)<2000'], // 95%的请求应在2秒内完成
    http_req_failed: ['rate<0.01'],    // 错误率应低于1%
  },
};

const BASE_URL = 'http://localhost:8000';

// 每个虚拟用户执行的主函数
export default function () {
  // 1. 测试获取图书列表（公开接口，无需认证）
  let res = http.get(`${BASE_URL}/books`);
  check(res, {
    'GET /books status 200': (r) => r.status === 200,
  });

  // 2. 测试搜索图书
  res = http.post(`${BASE_URL}/search?query=test&page=1&size=10`);
  check(res, {
    'POST /search status 200': (r) => r.status === 200,
  });

  // 3. 测试登录（如果需要，使用已有的测试账号）
  res = http.post(`${BASE_URL}/auth/login?email=test@example.com&password=test123`);
  check(res, {
    'POST /auth/login status 200': (r) => r.status === 200,
  });

  // 每个虚拟用户执行完后暂停1-3秒
  sleep(Math.random() * 2 + 1);
}