package com.hmdp;

import cn.hutool.core.util.RandomUtil;
import com.hmdp.dto.LoginFormDTO;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.entity.User;
import com.hmdp.mapper.UserMapper;
import com.hmdp.service.impl.ShopServiceImpl;
import com.hmdp.service.impl.UserServiceImpl;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RedisIdWoker;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;

import javax.annotation.Resource;
import java.io.BufferedWriter;
import java.io.FileWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@SpringBootTest
class HmDianPingApplicationTests {

    @Resource
    private ShopServiceImpl shopService;

    @Resource
    private CacheClient cacheClient;

    @Resource
    private RedisIdWoker redisIdWoker;

    @Resource
    private UserMapper userMapper;

    @Resource
    private UserServiceImpl userServiceImpl;

    @Resource
    private StringRedisTemplate stringRedisTemplate;


    /**
     * 为用户表中所有用户批量登录，token 由 login() 自动存入 Redis（login:token:{token}），
     * 并将 token 逐行写入项目根目录下的 tokens.txt 文件
     */
    @Test
    void testLoginAllUsers() throws Exception {
        // 1. 查询所有用户
        List<User> users = userMapper.selectList(null);
        System.out.println("共查询到 " + users.size() + " 个用户");

        // 2. 输出到项目根目录 tokens.txt
        String filePath = Paths.get(System.getProperty("user.dir"), "tokens.txt").toString();

        try (BufferedWriter writer = new BufferedWriter(new FileWriter(filePath, StandardCharsets.UTF_8))) {
            int success = 0;
            int fail = 0;

            for (User user : users) {
                String phone = user.getPhone();
                // 3. 生成 6 位验证码，预先写入 Redis（绕过 sendCode 发短信步骤）
                String code = RandomUtil.randomNumbers(6);
                stringRedisTemplate.opsForValue().set(
                        RedisConstants.LOGIN_CODE_KEY + phone,
                        code,
                        RedisConstants.LOGIN_CODE_TTL,
                        TimeUnit.MINUTES
                );

                // 4. 构造登录表单并执行登录
                LoginFormDTO loginForm = new LoginFormDTO();
                loginForm.setPhone(phone);
                loginForm.setCode(code);

                Result result = userServiceImpl.login(loginForm, null);

                // 5. 登录成功则写入 token（login 内部已自动存入 Redis）
                if (result.getSuccess() && result.getData() != null) {
                    writer.write(result.getData().toString());
                    writer.newLine();
                    success++;
                } else {
                    System.err.println("登录失败 user=" + user.getId());
                    fail++;
                }
            }
            System.out.println("登录完成: 成功=" + success + ", 失败=" + fail);
            System.out.println("tokens 已保存至: " + filePath);
        }
    }

    @Test
    void testSaveShop(){
        Shop shop = shopService.getById(1L);
        cacheClient.setWithLogicalExpire(RedisConstants.CACHE_SHOP_KEY + 1L, shop, 10L, TimeUnit.SECONDS);
    }
    /**线程池，用于测试id工作类*/
    private ExecutorService es = Executors.newFixedThreadPool(500);
    @Test
    void testIdWoker() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(300);

        Runnable task = () -> {
            for (int i = 0; i < 100; i++) {
                long id = redisIdWoker.nextId("order");
                System.out.println("id: " + id);
            }
            latch.countDown();
        };
        long begin = System.currentTimeMillis();
        for (int i = 0; i < 300; i++) {
            es.execute(task);
        }
        latch.await();
        long end = System.currentTimeMillis();
        System.out.println("time: " + (end - begin));
    }

    /*把店铺数据按类型分别存入redis-数据结构GEO*/
    @Test
    void loadShopData(){
        //1.查询店铺信息
        List<Shop> list = shopService.list();
        //2.把店铺分组，按照typeId分组，typeId一致的放到一个集合,以typeId为key，店铺集合为value
        Map<Long, List<Shop>> map = list.stream().collect(Collectors.groupingBy(Shop::getTypeId));
        //3.分批完成写入redis
        for (Map.Entry<Long, List<Shop>> entry : map.entrySet()) {
            //3.1获取类型id
            Long typeId = entry.getKey();
            String key = RedisConstants.SHOP_GEO_KEY + typeId;
            //3.2获取同类型的店铺集合
            List<Shop> shops = entry.getValue();
            List<RedisGeoCommands.GeoLocation<String>> locations = new ArrayList<>(shops.size());
            //3.3写入redis GEOADD key 经度 纬度 member
            for (Shop shop : shops) {
                //stringRedisTemplate.opsForGeo().add(key, new Point(shop.getX(),shop.getY()), shop.getId().toString());
                locations.add(new RedisGeoCommands.GeoLocation<>(
                        shop.getId().toString(),
                        new Point(shop.getX(),shop.getY())
                ));
            }
            stringRedisTemplate.opsForGeo().add(key, locations);
        }
    }

    /**测试HyperLogLog---UV统计*/
    @Test
    void testHyperLogLog(){
        String[] values = new String[1000];
        int j=0;
        for(int i=0;i<1000000;i++){
            j=i%1000;
            values[j]="user_"+i;
            if(j==999){
                //发送到redis
                stringRedisTemplate.opsForHyperLogLog().add("hl2",values);
            }
        }
        //统计数量
        Long count = stringRedisTemplate.opsForHyperLogLog().size("hl2");
        System.out.println("count: " + count);
    }

}

