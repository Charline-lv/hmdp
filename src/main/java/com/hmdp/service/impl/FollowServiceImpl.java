package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Follow;
import com.hmdp.entity.User;
import com.hmdp.mapper.FollowMapper;
import com.hmdp.service.IFollowService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.service.IUserService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.UserHolder;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class FollowServiceImpl extends ServiceImpl<FollowMapper, Follow> implements IFollowService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private IUserService userService;

    //关注用户或取消关注用户
    @Override
    public Result follow(Long followUserId, Boolean isFollow) {
        //获取当前登录用户id
        Long userId = UserHolder.getUser().getId();
        String key = RedisConstants.FOLLOWS_KEY + userId;
        //1.判断到底是关注还是取消关注
        if (isFollow) {
            //2.关注，新增数据
            Follow follow = new Follow();
            follow.setUserId(userId);
            follow.setFollowUserId(followUserId);
            boolean isSuccess = save(follow);
            if(isSuccess){
                //把关注用户id，放入redis的set集合 key是当前用户id，value是关注用户id
                //关注用户id，是long类型，所以要转换为字符串
                stringRedisTemplate.opsForSet().add(key, followUserId.toString());
            }

        }else{
            //3.取消关注，删除数据 delete from tb_follow where user_id = ? and follow_user_id = ?
            boolean isSuccess = remove(new QueryWrapper<Follow>()
                    .eq("user_id", userId)
                    .eq("follow_user_id", followUserId));
            if(isSuccess){
                //4.从redis的set集合中删除关注用户id
                stringRedisTemplate.opsForSet().remove(key, followUserId.toString());
            }
        }

        return Result.ok();
    }

    //判断是否关注
    @Override
    public Result isFollow(Long followUserId) {
        //获取当前登录用户id
        Long userId = UserHolder.getUser().getId();
        //1.查询是否关注 select count(*) from tb_follow where user_id = ? and follow_user_id = ?
        Integer count = query().eq("user_id", userId)
                .eq("follow_user_id", followUserId)
                .count();
        return Result.ok(count > 0);
    }

    //查询共同关注用户列表
    @Override
    public Result followCommons(Long id) {
        //获取当前登录用户id
        Long userId = UserHolder.getUser().getId();
        String key = RedisConstants.FOLLOWS_KEY + userId;
        //1.求交集，获取共同关注用户id
        String key2 = RedisConstants.FOLLOWS_KEY + id;
        Set<String> commons = stringRedisTemplate.opsForSet().intersect(key, key2);
        //判断共同关注用户id是否为空
        if(commons.isEmpty() || commons==null){
            return Result.ok(Collections.emptyList());
        }
        //2.解析id集合，将共同关注用户id转换为long类型
        List<Long> commonUserIds = commons.stream().map(Long::valueOf).collect(Collectors.toList());
        //3.查询用户信息
        List<UserDTO> users = userService.listByIds(commonUserIds)
                .stream()
                .map(user -> BeanUtil.copyProperties(user, UserDTO.class))
                .collect(Collectors.toList());
        return Result.ok(users);
    }
}
